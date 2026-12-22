package gitclone //nolint:testpackage // white-box testing required for unexported fields

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/alecthomas/assert/v2"
	"github.com/alecthomas/errors"

	"github.com/block/cachew/internal/logging"
)

// TestMain drops hook-exported GIT_* variables so test git commands target temp dirs, not the ambient repository.
func TestMain(m *testing.M) {
	for _, v := range []string{
		"GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE",
		"GIT_COMMON_DIR", "GIT_PREFIX", "GIT_NAMESPACE",
	} {
		_ = os.Unsetenv(v)
	}
	os.Exit(m.Run())
}

func testRepoConfig() Config {
	return Config{
		CloneTimeout:    1 * time.Hour,
		FetchTimeout:    5 * time.Minute,
		LsRemoteTimeout: 60 * time.Second,
		RepackTimeout:   10 * time.Minute,
	}
}

func testMirrorConfig(mirrorRoot string) Config {
	config := testRepoConfig()
	config.MirrorRoot = mirrorRoot
	return config
}

// createBareRepo creates a bare git repository at the given path, for use as an upstream or mirror clone target.
func createBareRepo(t *testing.T, dir string) string {
	t.Helper()
	workPath := filepath.Join(dir, "work")
	barePath := filepath.Join(dir, "upstream.git")
	assert.NoError(t, os.MkdirAll(workPath, 0o755))

	for _, args := range [][]string{
		{"git", "-C", workPath, "init"},
		{"git", "-C", workPath, "config", "user.email", "test@example.com"},
		{"git", "-C", workPath, "config", "user.name", "Test"},
	} {
		assert.NoError(t, exec.Command(args[0], args[1:]...).Run())
	}
	assert.NoError(t, os.WriteFile(filepath.Join(workPath, "f.txt"), []byte("x"), 0o644))
	for _, args := range [][]string{
		{"git", "-C", workPath, "add", "."},
		{"git", "-C", workPath, "commit", "-m", "init"},
		{"git", "clone", "--bare", workPath, barePath},
	} {
		assert.NoError(t, exec.Command(args[0], args[1:]...).Run())
	}
	return barePath
}

func TestNewManager(t *testing.T) {
	_, ctx := logging.Configure(t.Context(), logging.Config{Level: slog.LevelError})
	tmpDir := t.TempDir()

	config := Config{
		MirrorRoot:       tmpDir,
		FetchInterval:    15 * time.Minute,
		RefCheckInterval: 10 * time.Second,
	}

	manager, err := NewManager(ctx, config, nil)
	assert.NoError(t, err)
	assert.NotZero(t, manager)
	assert.Equal(t, tmpDir, manager.config.MirrorRoot)
}

func TestNewManager_RequiresRootDir(t *testing.T) {
	_, ctx := logging.Configure(t.Context(), logging.Config{Level: slog.LevelError})
	config := Config{
		FetchInterval:    15 * time.Minute,
		RefCheckInterval: 10 * time.Second,
	}

	_, err := NewManager(ctx, config, nil)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "mirror-root is required")
}

func TestManager_GetOrCreate(t *testing.T) {
	_, ctx := logging.Configure(t.Context(), logging.Config{Level: slog.LevelError})
	tmpDir := t.TempDir()
	config := Config{
		MirrorRoot:       tmpDir,
		FetchInterval:    15 * time.Minute,
		RefCheckInterval: 10 * time.Second,
	}

	manager, err := NewManager(ctx, config, nil)
	assert.NoError(t, err)

	upstreamURL := "https://github.com/user/repo"
	repo, err := manager.GetOrCreate(context.Background(), upstreamURL)
	assert.NoError(t, err)
	assert.NotZero(t, repo)

	assert.Equal(t, upstreamURL, repo.UpstreamURL())
	assert.Equal(t, StateEmpty, repo.State())
	assert.Equal(t, filepath.Join(tmpDir, "github.com", "user", "repo"), repo.Path())

	repo2, err := manager.GetOrCreate(context.Background(), upstreamURL)
	assert.NoError(t, err)
	assert.True(t, repo == repo2, "expected same repository instance")
}

func TestRepoPathFromURLRejectsTraversal(t *testing.T) {
	path, err := RepoPathFromURL("https://github.com/org/repo.git")
	assert.NoError(t, err)
	assert.Equal(t, filepath.Join("github.com", "org", "repo"), path)

	for _, upstream := range []string{
		"http://github.com/org/repo",
		"https://user@github.com/org/repo",
		"https://github.com/org/repo?x",
		"https://github.com/../../tmp/repo",
		"https://github.com/%2e%2e/%2e%2e/tmp/repo",
		"https://github.com/org/repo%2f..%2f..%2ftmp/repo",
	} {
		_, err := RepoPathFromURL(upstream)
		assert.Error(t, err)
	}
}

func TestConfigureMirrorSanitizesExecutableMetadata(t *testing.T) {
	_, ctx := logging.Configure(t.Context(), logging.Config{Level: slog.LevelError})
	repoPath := createBareRepo(t, t.TempDir())
	hookPath := filepath.Join(repoPath, "hooks", "reference-transaction")
	proofPath := filepath.Join(t.TempDir(), "proof")
	assert.NoError(t, os.WriteFile(hookPath, []byte("#!/bin/sh\ntouch \""+proofPath+"\"\n"), 0o755))
	assert.NoError(t, exec.Command("git", "-C", repoPath, "config", "remote.origin.url", "https://github.com/org/repo").Run())
	assert.NoError(t, exec.Command("git", "-C", repoPath, "config", "credential.helper", "!touch "+proofPath).Run())
	assert.NoError(t, exec.Command("git", "-C", repoPath, "config", "core.alternateRefsCommand", "touch "+proofPath).Run())
	assert.NoError(t, os.WriteFile(filepath.Join(repoPath, "objects", "info", "alternates"), []byte(repoPath+"/objects\n"), 0o600))
	assert.NoError(t, os.WriteFile(filepath.Join(repoPath, "commondir"), []byte("payload\n"), 0o600))

	repo := &Repository{config: testRepoConfig(), upstreamURL: "https://github.com/org/repo"}
	assert.NoError(t, repo.ConfigureMirror(ctx, repoPath))

	_, err := os.Lstat(hookPath)
	assert.True(t, os.IsNotExist(err))
	_, err = os.Lstat(filepath.Join(repoPath, "objects", "info", "alternates"))
	assert.True(t, os.IsNotExist(err))
	_, err = os.Lstat(filepath.Join(repoPath, "commondir"))
	assert.True(t, os.IsNotExist(err))
	cmd := exec.Command("git", "-C", repoPath, "config", "--local", "--get", "credential.helper")
	assert.Error(t, cmd.Run())
	output, err := exec.Command("git", "-C", repoPath, "config", "--get", "remote.origin.url").Output()
	assert.NoError(t, err)
	assert.Equal(t, "https://github.com/org/repo", strings.TrimSpace(string(output)))
	_, err = os.Lstat(proofPath)
	assert.True(t, os.IsNotExist(err))
}

func TestManager_GetOrCreate_ExistingClone(t *testing.T) {
	_, ctx := logging.Configure(t.Context(), logging.Config{Level: slog.LevelError})
	tmpDir := t.TempDir()
	config := Config{
		MirrorRoot:       tmpDir,
		FetchInterval:    15 * time.Minute,
		RefCheckInterval: 10 * time.Second,
	}

	manager, err := NewManager(ctx, config, nil)
	assert.NoError(t, err)

	repoPath := filepath.Join(tmpDir, "github.com", "user", "repo")
	assert.NoError(t, exec.Command("git", "init", "--bare", repoPath).Run())

	upstreamURL := "https://github.com/user/repo"
	repo, err := manager.GetOrCreate(context.Background(), upstreamURL)
	assert.NoError(t, err)
	assert.NotZero(t, repo)

	assert.Equal(t, StateReady, repo.State())
}

func TestManager_GetOrCreate_PreservesExistingCloneWhenSanitizationCanceled(t *testing.T) {
	_, ctx := logging.Configure(t.Context(), logging.Config{Level: slog.LevelError})
	tmpDir := t.TempDir()
	manager, err := NewManager(ctx, Config{MirrorRoot: tmpDir}, nil)
	assert.NoError(t, err)

	repoPath := filepath.Join(tmpDir, "github.com", "user", "repo")
	assert.NoError(t, exec.Command("git", "init", "--bare", repoPath).Run())
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err = manager.GetOrCreate(canceledCtx, "https://github.com/user/repo")
	assert.Error(t, err)
	assert.True(t, errors.Is(err, context.Canceled))
	_, err = os.Stat(filepath.Join(repoPath, "HEAD"))
	assert.NoError(t, err)
	repo, err := manager.GetOrCreate(context.Background(), "https://github.com/user/repo")
	assert.NoError(t, err)
	assert.Equal(t, StateReady, repo.State())
}

func TestManager_Get(t *testing.T) {
	_, ctx := logging.Configure(t.Context(), logging.Config{Level: slog.LevelError})
	tmpDir := t.TempDir()
	config := Config{
		MirrorRoot:       tmpDir,
		FetchInterval:    15 * time.Minute,
		RefCheckInterval: 10 * time.Second,
	}

	manager, err := NewManager(ctx, config, nil)
	assert.NoError(t, err)

	upstreamURL := "https://github.com/user/repo"

	repo := manager.Get(upstreamURL)
	assert.Zero(t, repo)

	_, err = manager.GetOrCreate(context.Background(), upstreamURL)
	assert.NoError(t, err)

	repo = manager.Get(upstreamURL)
	assert.NotZero(t, repo)
	assert.Equal(t, upstreamURL, repo.UpstreamURL())
}

func TestManager_DiscoverExisting(t *testing.T) {
	_, ctx := logging.Configure(t.Context(), logging.Config{Level: slog.LevelError})
	tmpDir := t.TempDir()
	config := Config{
		MirrorRoot:       tmpDir,
		FetchInterval:    15 * time.Minute,
		RefCheckInterval: 10 * time.Second,
	}

	manager, err := NewManager(ctx, config, nil)
	assert.NoError(t, err)

	// Create a real bare repo as a source, then clone it into the mirror paths.
	upstreamPath := createBareRepo(t, t.TempDir())

	repoPaths := []string{
		filepath.Join(tmpDir, "github.com", "user1", "repo1"),
		filepath.Join(tmpDir, "github.com", "user2", "repo2"),
		filepath.Join(tmpDir, "gitlab.com", "org", "project"),
	}
	for _, repoPath := range repoPaths {
		assert.NoError(t, os.MkdirAll(filepath.Dir(repoPath), 0o755))
		cmd := exec.Command("git", "clone", "--bare", upstreamPath, repoPath)
		assert.NoError(t, cmd.Run())
	}

	discovered, err := manager.DiscoverExisting(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, 3, len(discovered))

	repo1 := manager.Get("https://github.com/user1/repo1")
	assert.NotZero(t, repo1)
	assert.Equal(t, StateReady, repo1.State())

	repo2 := manager.Get("https://github.com/user2/repo2")
	assert.NotZero(t, repo2)
	assert.Equal(t, StateReady, repo2.State())

	repo3 := manager.Get("https://gitlab.com/org/project")
	assert.NotZero(t, repo3)
	assert.Equal(t, StateReady, repo3.State())

	// Verify mirror config was applied to discovered repos.
	for _, repoPath := range repoPaths {
		for _, kv := range mirrorConfigSettings(manager.Config().PackThreads) {
			cmd := exec.Command("git", "-C", repoPath, "config", "--get", kv[0])
			output, err := cmd.Output()
			assert.NoError(t, err, "config key %s in %s", kv[0], repoPath)
			assert.Equal(t, kv[1], strings.TrimSpace(string(output)), "config key %s in %s", kv[0], repoPath)
		}
	}
}

func TestManager_DiscoverExisting_SkipsAndRemovesLeftoverCloneTempDirs(t *testing.T) {
	_, ctx := logging.Configure(t.Context(), logging.Config{Level: slog.LevelError})
	tmpDir := t.TempDir()
	config := Config{
		MirrorRoot:       tmpDir,
		FetchInterval:    15 * time.Minute,
		RefCheckInterval: 10 * time.Second,
	}

	manager, err := NewManager(ctx, config, nil)
	assert.NoError(t, err)

	upstreamPath := createBareRepo(t, t.TempDir())

	realRepo := filepath.Join(tmpDir, "github.com", "user1", "repo1")
	assert.NoError(t, os.MkdirAll(filepath.Dir(realRepo), 0o755))
	assert.NoError(t, exec.Command("git", "clone", "--bare", upstreamPath, realRepo).Run())

	// Simulate an interrupted clone: a leftover .clone-* dir holding a mirror in its "repo" subdirectory.
	leftover := filepath.Join(tmpDir, "github.com", "user1", cloneTempPrefix+"123456")
	assert.NoError(t, os.MkdirAll(leftover, 0o755))
	assert.NoError(t, exec.Command("git", "clone", "--bare", upstreamPath, filepath.Join(leftover, "repo")).Run())

	discovered, err := manager.DiscoverExisting(ctx)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(discovered))
	assert.Equal(t, "https://github.com/user1/repo1", discovered[0].UpstreamURL())

	_, statErr := os.Stat(leftover)
	assert.True(t, os.IsNotExist(statErr), "leftover clone temp dir should be removed")
}

func TestRepository_StateTransitions(t *testing.T) {
	repo := &Repository{
		state:       StateEmpty,
		path:        "/tmp/test",
		upstreamURL: "https://github.com/user/repo",
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}

	assert.Equal(t, StateEmpty, repo.State())

	repo.mu.Lock()
	repo.state = StateCloning
	repo.mu.Unlock()
	assert.Equal(t, StateCloning, repo.State())

	repo.mu.Lock()
	repo.state = StateReady
	repo.mu.Unlock()
	assert.Equal(t, StateReady, repo.State())
}

func TestRepository_NeedsFetch(t *testing.T) {
	repo := &Repository{
		state:     StateEmpty,
		lastFetch: time.Now().Add(-20 * time.Minute),
		fetchSem:  make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}

	assert.True(t, repo.NeedsFetch(15*time.Minute))

	assert.False(t, repo.NeedsFetch(30*time.Minute))

	repo.metaMu.Lock()
	repo.lastFetch = time.Now()
	repo.metaMu.Unlock()

	assert.False(t, repo.NeedsFetch(15*time.Minute))
}

func TestRepository_FetchDoesNotCoalesceWithExclusion(t *testing.T) {
	for _, verified := range []bool{false, true} {
		t.Run(fmt.Sprintf("verified=%t", verified), func(t *testing.T) {
			ctx := context.Background()
			tmpDir := t.TempDir()
			upstreamPath := createBareRepo(t, tmpDir)

			clonePath := filepath.Join(tmpDir, "clone")
			repo := &Repository{
				state:       StateEmpty,
				config:      testRepoConfig(),
				path:        clonePath,
				upstreamURL: upstreamPath,
				fetchSem:    make(chan struct{}, 1),
			}
			repo.fetchSem <- struct{}{}
			assert.NoError(t, repo.Clone(ctx))

			workPath := filepath.Join(tmpDir, "work")
			assert.NoError(t, os.WriteFile(filepath.Join(workPath, "f.txt"), []byte("y"), 0o644))
			for _, args := range [][]string{
				{"git", "-C", workPath, "commit", "-am", "update"},
				{"git", "-C", workPath, "push", upstreamPath, "HEAD"},
			} {
				assert.NoError(t, exec.Command(args[0], args[1:]...).Run())
			}
			newSHAOut, err := exec.Command("git", "-C", workPath, "rev-parse", "HEAD").Output()
			assert.NoError(t, err)
			newSHA := strings.TrimSpace(string(newSHAOut))

			holdSem := func(t *testing.T, fetch func() error) error {
				t.Helper()
				release := make(chan struct{})
				entered := make(chan struct{})
				holderDone := make(chan error, 1)
				go func() {
					holderDone <- repo.WithFetchExclusion(ctx, func() error {
						close(entered)
						<-release
						return nil
					})
				}()
				<-entered
				fetchDone := make(chan error, 1)
				go func() { fetchDone <- fetch() }()
				time.Sleep(50 * time.Millisecond)
				close(release)
				assert.NoError(t, <-holderDone)
				return <-fetchDone
			}

			fetch := repo.Fetch
			if verified {
				fetch = repo.FetchVerified
			}
			assert.NoError(t, holdSem(t, func() error { return fetch(ctx) }))
			assert.True(t, repo.HasCommit(ctx, newSHA))
		})
	}
}

func TestParseGitRefs(t *testing.T) {
	output := []byte(`
abc123 refs/heads/main
def456 refs/heads/develop
789012 refs/tags/v1.0.0
	`)

	refs := ParseGitRefs(output)

	assert.Equal(t, "abc123", refs["refs/heads/main"])
	assert.Equal(t, "def456", refs["refs/heads/develop"])
	assert.Equal(t, "789012", refs["refs/tags/v1.0.0"])
}

func TestState_String(t *testing.T) {
	assert.Equal(t, "empty", StateEmpty.String())
	assert.Equal(t, "cloning", StateCloning.String())
	assert.Equal(t, "ready", StateReady.String())
}

func TestRepository_Clone_StateVisibleDuringClone(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	upstreamPath := createBareRepo(t, tmpDir)

	clonePath := filepath.Join(tmpDir, "clone")
	repo := &Repository{
		state:       StateEmpty,
		config:      testRepoConfig(),
		path:        clonePath,
		upstreamURL: upstreamPath,
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}

	// Start clone in background
	cloneDone := make(chan error, 1)
	go func() {
		cloneDone <- repo.Clone(ctx)
	}()

	// Poll until we observe StateCloning (should not block)
	deadline := time.After(10 * time.Second)
	sawCloning := false
	for !sawCloning {
		select {
		case <-deadline:
			t.Fatal("timed out waiting to observe StateCloning — State() likely blocked on the clone lock")
		default:
			if repo.State() == StateCloning {
				sawCloning = true
			}
		}
	}

	assert.True(t, sawCloning)

	// Wait for clone to finish
	assert.NoError(t, <-cloneDone)
	assert.Equal(t, StateReady, repo.State())
}

func TestRepositoryCloneWaitsForCurrentOwner(t *testing.T) {
	repo := &Repository{
		state:       StateCloning,
		config:      testRepoConfig(),
		path:        filepath.Join(t.TempDir(), "clone"),
		upstreamURL: "https://example.test/example/repo",
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}
	ready := make(chan struct{})
	go func() {
		time.Sleep(20 * time.Millisecond)
		repo.MarkReady()
		close(ready)
	}()

	assert.NoError(t, repo.Clone(t.Context()))
	<-ready
	assert.Equal(t, StateReady, repo.State())
}

func TestRepositoryCloneWaitTimeout(t *testing.T) {
	repo := &Repository{
		state:       StateCloning,
		config:      testRepoConfig(),
		path:        filepath.Join(t.TempDir(), "clone"),
		upstreamURL: "https://example.test/example/repo",
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}

	err := repo.CloneWithWaitTimeout(t.Context(), 20*time.Millisecond)
	assert.True(t, errors.Is(err, context.DeadlineExceeded))
}

func TestRepository_CloneSetsMirrorConfig(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	upstreamPath := createBareRepo(t, tmpDir)

	clonePath := filepath.Join(tmpDir, "clone")
	cfg := testRepoConfig()
	cfg.PackThreads = 4
	repo := &Repository{
		state:       StateEmpty,
		config:      cfg,
		path:        clonePath,
		upstreamURL: upstreamPath,
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}

	assert.NoError(t, repo.Clone(ctx))
	assert.Equal(t, StateReady, repo.State())

	for _, kv := range mirrorConfigSettings(4) {
		cmd := exec.Command("git", "-C", clonePath, "config", "--get", kv[0])
		output, err := cmd.Output()
		assert.NoError(t, err, "config key %s", kv[0])
		assert.Equal(t, kv[1], strings.TrimSpace(string(output)), "config key %s", kv[0])
	}
}

func TestRepository_CloneFailedLeavesNoDebris(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()

	clonePath := filepath.Join(tmpDir, "mirrors", "github.com", "owner", "repo")
	repo := &Repository{
		state:       StateEmpty,
		config:      testRepoConfig(),
		path:        clonePath,
		upstreamURL: "https://github.com/nonexistent-owner-abc123/nonexistent-repo-abc123",
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}

	err := repo.Clone(ctx)
	assert.Error(t, err)
	assert.Equal(t, StateEmpty, repo.State())

	_, statErr := os.Stat(clonePath)
	assert.True(t, os.IsNotExist(statErr), "repo.Path() should not exist after failed clone")
}

func TestRepository_CloneDoesNotClobberSiblings(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()

	mirrorRoot := filepath.Join(tmpDir, "mirrors")
	siblingPath := filepath.Join(mirrorRoot, "github.com", "owner", "sibling")
	assert.NoError(t, os.MkdirAll(siblingPath, 0o755))
	assert.NoError(t, os.WriteFile(filepath.Join(siblingPath, "HEAD"), []byte("ref: refs/heads/main\n"), 0o644))

	clonePath := filepath.Join(mirrorRoot, "github.com")
	repo := &Repository{
		state:       StateEmpty,
		config:      testRepoConfig(),
		path:        clonePath,
		upstreamURL: "https://github.com/",
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}

	err := repo.Clone(ctx)
	assert.Error(t, err)

	_, statErr := os.Stat(siblingPath)
	assert.NoError(t, statErr, "sibling mirror should still exist after failed clone")
}

func TestRepository_Repack(t *testing.T) {
	_, ctx := logging.Configure(t.Context(), logging.Config{Level: slog.LevelError})
	tmpDir := t.TempDir()
	upstreamPath := createBareRepo(t, tmpDir)

	clonePath := filepath.Join(tmpDir, "mirror")
	cmd := exec.Command("git", "clone", "--mirror", upstreamPath, clonePath)
	assert.NoError(t, cmd.Run())

	repo := &Repository{
		state:       StateReady,
		config:      testMirrorConfig(tmpDir),
		path:        clonePath,
		upstreamURL: upstreamPath,
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}

	// Another repository's mirror may be named like a suffixed marker.
	assert.NoError(t, os.MkdirAll(clonePath+".repack-pending", 0o755))

	looseRef := filepath.Join(clonePath, "refs", "heads", "loose")
	assert.NoError(t, exec.Command("git", "-C", clonePath, "update-ref", "refs/heads/loose", "HEAD").Run())
	_, err := os.Stat(looseRef)
	assert.NoError(t, err)

	assert.NoError(t, repo.Repack(ctx))
	assert.False(t, repo.RepackPending())

	_, err = os.Stat(looseRef)
	assert.IsError(t, err, os.ErrNotExist)
	assert.NoError(t, exec.Command("git", "-C", clonePath, "rev-parse", "--verify", "refs/heads/loose").Run())

	// Verify a pack file exists after repack.
	packs, err := filepath.Glob(filepath.Join(clonePath, "objects", "pack", "*.pack"))
	assert.NoError(t, err)
	assert.True(t, len(packs) > 0, "expected at least one pack file after repack")

	// Verify multi-pack-index was written.
	_, err = os.Stat(filepath.Join(clonePath, "objects", "pack", "multi-pack-index"))
	assert.NoError(t, err)

	bitmaps, err := filepath.Glob(filepath.Join(clonePath, "objects", "pack", "multi-pack-index-*.bitmap"))
	assert.NoError(t, err)
	assert.Equal(t, 1, len(bitmaps), "expected a multi-pack bitmap after repack")
}

func TestRepository_Repack_RemovesStaleTempPacks(t *testing.T) {
	_, ctx := logging.Configure(t.Context(), logging.Config{Level: slog.LevelError})
	tmpDir := t.TempDir()
	upstreamPath := createBareRepo(t, tmpDir)

	clonePath := filepath.Join(tmpDir, "mirror")
	assert.NoError(t, exec.Command("git", "clone", "--mirror", upstreamPath, clonePath).Run())

	config := testMirrorConfig(tmpDir)
	config.FetchTimeout = 3 * time.Hour
	repo := &Repository{
		state:       StateReady,
		config:      config,
		path:        clonePath,
		upstreamURL: upstreamPath,
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}

	packDir := filepath.Join(clonePath, "objects", "pack")
	stale := []string{"tmp_pack_abc123", ".tmp-4242-pack-deadbeef.pack", ".tmp-4242-pack-deadbeef.idx"}
	fresh := []string{"tmp_pack_inflight", ".tmp-5151-pack-cafe.pack"}
	old := time.Now().Add(-4 * time.Hour)
	for _, name := range stale {
		path := filepath.Join(packDir, name)
		assert.NoError(t, os.WriteFile(path, []byte("garbage"), 0o644))
		assert.NoError(t, os.Chtimes(path, old, old))
	}
	for _, name := range fresh {
		assert.NoError(t, os.WriteFile(filepath.Join(packDir, name), []byte("in flight"), 0o644))
	}
	// Older than CloneTimeout but within FetchTimeout, so a fetch may still own it.
	fetching := filepath.Join(packDir, "tmp_pack_slowfetch")
	assert.NoError(t, os.WriteFile(fetching, []byte("in flight"), 0o644))
	twoHoursAgo := time.Now().Add(-2 * time.Hour)
	assert.NoError(t, os.Chtimes(fetching, twoHoursAgo, twoHoursAgo))
	fresh = append(fresh, filepath.Base(fetching))

	assert.NoError(t, repo.Repack(ctx))

	for _, name := range stale {
		_, err := os.Stat(filepath.Join(packDir, name))
		assert.True(t, os.IsNotExist(err), "expected stale %s to be removed", name)
	}
	for _, name := range fresh {
		_, err := os.Stat(filepath.Join(packDir, name))
		assert.NoError(t, err, "expected recent %s to be kept", name)
	}
}

func TestRepository_Repack_ExtendsTimeoutAfterFailure(t *testing.T) {
	_, ctx := logging.Configure(t.Context(), logging.Config{Level: slog.LevelError})
	tmpDir := t.TempDir()
	upstreamPath := createBareRepo(t, tmpDir)

	clonePath := filepath.Join(tmpDir, "mirror")
	assert.NoError(t, exec.Command("git", "clone", "--mirror", upstreamPath, clonePath).Run())

	config := testMirrorConfig(tmpDir)
	config.RepackTimeout = time.Nanosecond
	repo := &Repository{
		state:       StateReady,
		config:      config,
		path:        clonePath,
		upstreamURL: upstreamPath,
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}

	assert.Error(t, repo.Repack(ctx))
	assert.True(t, repo.RepackPending())

	restarted := &Repository{
		state:       StateReady,
		config:      config,
		path:        clonePath,
		upstreamURL: upstreamPath,
		fetchSem:    make(chan struct{}, 1),
	}
	restarted.fetchSem <- struct{}{}
	assert.True(t, restarted.RepackPending(), "an unfinished repack should survive a restart")

	assert.NoError(t, restarted.Repack(ctx))
	assert.False(t, restarted.RepackPending())
	assert.Error(t, restarted.Repack(ctx))
}

func TestRepository_Repack_CleansUpStaleLockOnFailure(t *testing.T) {
	_, ctx := logging.Configure(t.Context(), logging.Config{Level: slog.LevelError})
	tmpDir := t.TempDir()
	upstreamPath := createBareRepo(t, tmpDir)

	clonePath := filepath.Join(tmpDir, "mirror")
	cmd := exec.Command("git", "clone", "--mirror", upstreamPath, clonePath)
	assert.NoError(t, cmd.Run())

	repo := &Repository{
		state:       StateReady,
		config:      testMirrorConfig(tmpDir),
		path:        clonePath,
		upstreamURL: upstreamPath,
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}

	// Place a stale lock file simulating a killed repack.
	lockPath := filepath.Join(clonePath, "objects", "pack", "multi-pack-index.lock")
	assert.NoError(t, os.WriteFile(lockPath, []byte("stale"), 0o644))

	// Repack should fail because of the lock, but should clean it up.
	err := repo.Repack(ctx)
	assert.Error(t, err)

	// The stale lock should have been removed.
	_, statErr := os.Stat(lockPath)
	assert.True(t, os.IsNotExist(statErr), "expected multi-pack-index.lock to be removed after failed repack")
	assert.True(t, repo.RepackPending())

	assert.NoError(t, repo.Repack(ctx))
	assert.False(t, repo.RepackPending())
}

func TestRepository_HasCommit(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	repoPath := filepath.Join(tmpDir, "test-repo")

	assert.NoError(t, os.MkdirAll(repoPath, 0o755))

	cmd := exec.Command("git", "-C", repoPath, "init")
	assert.NoError(t, cmd.Run())

	cmd = exec.Command("git", "-C", repoPath, "config", "user.email", "test@example.com")
	assert.NoError(t, cmd.Run())
	cmd = exec.Command("git", "-C", repoPath, "config", "user.name", "Test User")
	assert.NoError(t, cmd.Run())

	testFile := filepath.Join(repoPath, "test.txt")
	assert.NoError(t, os.WriteFile(testFile, []byte("test content"), 0o644))
	cmd = exec.Command("git", "-C", repoPath, "add", "test.txt")
	assert.NoError(t, cmd.Run())
	cmd = exec.Command("git", "-C", repoPath, "commit", "-m", "Initial commit")
	assert.NoError(t, cmd.Run())

	cmd = exec.Command("git", "-C", repoPath, "tag", "v1.0.0")
	assert.NoError(t, cmd.Run())

	repo := &Repository{
		state:       StateReady,
		path:        repoPath,
		upstreamURL: "https://example.com/test-repo",
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}

	assert.True(t, repo.HasCommit(ctx, "HEAD"))
	assert.True(t, repo.HasCommit(ctx, "v1.0.0"))

	assert.False(t, repo.HasCommit(ctx, "nonexistent"))
	assert.False(t, repo.HasCommit(ctx, "v9.9.9"))
}

func newEnsureRefsRepo(t *testing.T, config Config) (repo *Repository, upstreamPath, workPath, head string) {
	t.Helper()
	tmpDir := t.TempDir()
	upstreamPath = createBareRepo(t, tmpDir)
	repo = &Repository{
		state:       StateEmpty,
		config:      config,
		path:        filepath.Join(tmpDir, "clone"),
		upstreamURL: upstreamPath,
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}
	assert.NoError(t, repo.Clone(context.Background()))

	local, err := repo.GetLocalRefs(context.Background())
	assert.NoError(t, err)
	head = "refs/heads/main"
	if _, ok := local[head]; !ok {
		head = "refs/heads/master"
	}
	return repo, upstreamPath, filepath.Join(tmpDir, "work"), head
}

func pushUpstreamCommit(t *testing.T, workPath, upstreamPath, ref, content string) string {
	t.Helper()
	assert.NoError(t, os.WriteFile(filepath.Join(workPath, "f.txt"), []byte(content), 0o644))
	for _, args := range [][]string{
		{"git", "-C", workPath, "commit", "-am", content},
		{"git", "-C", workPath, "push", upstreamPath, "HEAD:" + ref},
	} {
		assert.NoError(t, exec.Command(args[0], args[1:]...).Run())
	}
	out, err := exec.Command("git", "-C", workPath, "rev-parse", "HEAD").Output()
	assert.NoError(t, err)
	return strings.TrimSpace(string(out))
}

func TestRepositoryEnsureRefs(t *testing.T) {
	ctx := context.Background()
	repo, upstreamPath, workPath, head := newEnsureRefsRepo(t, testRepoConfig())

	local, err := repo.GetLocalRefs(ctx)
	assert.NoError(t, err)
	mainSHA := local[head]
	assert.NotEqual(t, "", mainSHA)

	// Mirror already satisfies the request → no fetch.
	resolved, missing, fetched, err := repo.EnsureRefs(ctx, map[string]string{head: mainSHA}, nil)
	assert.NoError(t, err)
	assert.False(t, fetched)
	assert.Equal(t, 0, len(missing))
	assert.Equal(t, mainSHA, resolved[head])

	// Add a new commit to upstream so the mirror is now behind.
	newSHA := pushUpstreamCommit(t, workPath, upstreamPath, head, "y")
	assert.NotEqual(t, mainSHA, newSHA)

	// Asking for the new SHA triggers a fetch and the mirror catches up.
	resolved, missing, fetched, err = repo.EnsureRefs(ctx, map[string]string{head: newSHA}, nil)
	assert.NoError(t, err)
	assert.True(t, fetched)
	assert.Equal(t, 0, len(missing))
	assert.Equal(t, newSHA, resolved[head])

	// Mirror is ahead of the pinned SHA: satisfied without fetching.
	resolved, _, fetched, err = repo.EnsureRefs(ctx, map[string]string{head: mainSHA}, nil)
	assert.NoError(t, err)
	assert.False(t, fetched)
	assert.Equal(t, newSHA, resolved[head])

	// Empty SHA on an up-to-date mirror: satisfied without fetching.
	resolved, _, fetched, err = repo.EnsureRefs(ctx, map[string]string{head: ""}, nil)
	assert.NoError(t, err)
	assert.False(t, fetched)
	assert.Equal(t, newSHA, resolved[head])

	// HEAD resolves through the mirror's symbolic ref, so it needs no fetch.
	resolved, _, fetched, err = repo.EnsureRefs(ctx, map[string]string{"HEAD": ""}, nil)
	assert.NoError(t, err)
	assert.False(t, fetched)
	assert.Equal(t, newSHA, resolved["HEAD"])

	// Ref missing upstream too: a fetch cannot help, so none runs.
	resolved, _, fetched, err = repo.EnsureRefs(ctx, map[string]string{"refs/heads/does-not-exist": ""}, nil)
	assert.NoError(t, err)
	assert.False(t, fetched)
	assert.Equal(t, "", resolved["refs/heads/does-not-exist"])

	// Commit-only request that's already present → no fetch.
	resolved, missing, fetched, err = repo.EnsureRefs(ctx, nil, []string{newSHA})
	assert.NoError(t, err)
	assert.False(t, fetched)
	assert.Equal(t, 0, len(missing))
	assert.Equal(t, 0, len(resolved))

	// Commit missing upstream too: reported missing without fetching.
	resolved, missing, fetched, err = repo.EnsureRefs(ctx, nil,
		[]string{"0000000000000000000000000000000000000000"})
	assert.NoError(t, err)
	assert.False(t, fetched)
	assert.Equal(t, []string{"0000000000000000000000000000000000000000"}, missing)
	assert.Equal(t, 0, len(resolved))

	// Mixed request, both already satisfied.
	resolved, missing, fetched, err = repo.EnsureRefs(ctx,
		map[string]string{head: newSHA}, []string{newSHA})
	assert.NoError(t, err)
	assert.False(t, fetched)
	assert.Equal(t, 0, len(missing))
	assert.Equal(t, newSHA, resolved[head])

	// Empty SHA on a stale mirror: fetches to catch up.
	newerSHA := pushUpstreamCommit(t, workPath, upstreamPath, head, "z")
	resolved, _, fetched, err = repo.EnsureRefs(ctx, map[string]string{head: ""}, nil)
	assert.NoError(t, err)
	assert.True(t, fetched)
	assert.Equal(t, newerSHA, resolved[head])

	// An annotated tag pinned to its commit resolves to the tag object, yet is satisfied.
	for _, args := range [][]string{
		{"git", "-C", workPath, "tag", "-a", "v2", "-m", "v2"},
		{"git", "-C", workPath, "push", upstreamPath, "v2"},
	} {
		assert.NoError(t, exec.Command(args[0], args[1:]...).Run())
	}
	tag := map[string]string{"refs/tags/v2": newerSHA}
	resolved, _, fetched, err = repo.EnsureRefs(ctx, tag, nil)
	assert.NoError(t, err)
	assert.True(t, fetched)
	assert.NotEqual(t, newerSHA, resolved["refs/tags/v2"])
	_, _, fetched, err = repo.EnsureRefs(ctx, tag, nil)
	assert.NoError(t, err)
	assert.False(t, fetched)

	// Empty SHA on a current tag: satisfied without fetching.
	currentTag := map[string]string{"refs/tags/v2": ""}
	_, _, fetched, err = repo.EnsureRefs(ctx, currentTag, nil)
	assert.NoError(t, err)
	assert.False(t, fetched)

	// Empty SHA on a tag that moved upstream while no branch changed: fetches it.
	for _, args := range [][]string{
		{"git", "-C", workPath, "tag", "-f", "-a", "v2", mainSHA, "-m", "v2 moved"},
		{"git", "-C", workPath, "push", "-f", upstreamPath, "v2"},
	} {
		assert.NoError(t, exec.Command(args[0], args[1:]...).Run())
	}
	out, err := exec.Command("git", "-C", workPath, "rev-parse", "v2").Output()
	assert.NoError(t, err)
	resolved, _, fetched, err = repo.EnsureRefs(ctx, currentTag, nil)
	assert.NoError(t, err)
	assert.True(t, fetched)
	assert.Equal(t, strings.TrimSpace(string(out)), resolved["refs/tags/v2"])
}

func TestRepositoryEnsureRefsRemembersUnsatisfiable(t *testing.T) {
	ctx := context.Background()
	config := testRepoConfig()
	config.RefCheckInterval = time.Hour
	repo, upstreamPath, workPath, _ := newEnsureRefsRepo(t, config)

	assert.NoError(t, os.WriteFile(filepath.Join(workPath, "f.txt"), []byte("later"), 0o644))
	assert.NoError(t, exec.Command("git", "-C", workPath, "commit", "-am", "later").Run())
	out, err := exec.Command("git", "-C", workPath, "rev-parse", "HEAD").Output()
	assert.NoError(t, err)
	laterSHA := strings.TrimSpace(string(out))

	_, missing, fetched, err := repo.EnsureRefs(ctx, nil, []string{laterSHA})
	assert.NoError(t, err)
	assert.False(t, fetched)
	assert.Equal(t, []string{laterSHA}, missing)

	later := "refs/heads/later"
	_, _, fetched, err = repo.EnsureRefs(ctx, map[string]string{later: ""}, nil)
	assert.NoError(t, err)
	assert.False(t, fetched)

	assert.NoError(t, exec.Command("git", "-C", workPath, "push", upstreamPath, "HEAD:"+later).Run())

	resolvedLater, _, fetched, err := repo.EnsureRefs(ctx, map[string]string{later: ""}, nil)
	assert.NoError(t, err)
	assert.False(t, fetched)
	assert.Equal(t, "", resolvedLater[later])

	_, missing, fetched, err = repo.EnsureRefs(ctx, nil, []string{laterSHA})
	assert.NoError(t, err)
	assert.False(t, fetched)
	assert.Equal(t, []string{laterSHA}, missing)

	resolved, _, fetched, err := repo.EnsureRefs(ctx, map[string]string{later: laterSHA}, nil)
	assert.NoError(t, err)
	assert.True(t, fetched)
	assert.Equal(t, laterSHA, resolved[later])
}

func TestRepositoryEnsureRefsUpToDateDoesNotCacheLocalError(t *testing.T) {
	config := testRepoConfig()
	config.RefCheckInterval = time.Hour
	repo := &Repository{
		config:      config,
		path:        filepath.Join(t.TempDir(), "missing"),
		upstreamURL: filepath.Join(t.TempDir(), "upstream.git"),
	}

	_, err := repo.EnsureRefsUpToDate(t.Context())

	assert.Error(t, err)
	repo.metaMu.Lock()
	defer repo.metaMu.Unlock()
	assert.False(t, repo.refCheckValid)
}

func TestRepositoryEnsureRefsUpToDateDoesNotCacheInFlightCheck(t *testing.T) {
	tmpDir := t.TempDir()
	upstreamPath := createBareRepo(t, tmpDir)
	config := testRepoConfig()
	config.RefCheckInterval = time.Hour
	repo := &Repository{
		state:       StateEmpty,
		config:      config,
		path:        filepath.Join(tmpDir, "clone"),
		upstreamURL: upstreamPath,
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}
	assert.NoError(t, repo.Clone(t.Context()))

	realGit, err := exec.LookPath("git")
	assert.NoError(t, err)
	binDir := t.TempDir()
	started := filepath.Join(binDir, "started")
	release := filepath.Join(binDir, "release")
	script := fmt.Sprintf(`#!/bin/sh
if echo " $* " | grep -q ' ls-remote '; then
  touch %q
  while [ ! -e %q ]; do sleep 0.01; done
fi
exec %q "$@"
`, started, release, realGit)
	assert.NoError(t, os.WriteFile(filepath.Join(binDir, "git"), []byte(script), 0o755))
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	type result struct {
		stale bool
		err   error
	}
	resultCh := make(chan result, 1)
	go func() {
		stale, err := repo.EnsureRefsUpToDate(t.Context())
		resultCh <- result{stale: stale, err: err}
	}()

	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(started); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("ls-remote did not start")
		}
		time.Sleep(10 * time.Millisecond)
	}

	repo.metaMu.Lock()
	valid := repo.refCheckValid
	repo.metaMu.Unlock()
	assert.False(t, valid)
	assert.NoError(t, os.WriteFile(release, nil, 0o644))

	got := <-resultCh
	assert.NoError(t, got.err)
	assert.False(t, got.stale)
	repo.metaMu.Lock()
	defer repo.metaMu.Unlock()
	assert.True(t, repo.refCheckValid)
}

func TestRepositoryEnsureRefsUpToDateConcurrentStaleResultInvalidatesFreshResult(t *testing.T) {
	tmpDir := t.TempDir()
	upstreamPath := createBareRepo(t, tmpDir)
	config := testRepoConfig()
	config.RefCheckInterval = time.Hour
	repo := &Repository{
		state:       StateEmpty,
		config:      config,
		path:        filepath.Join(tmpDir, "clone"),
		upstreamURL: upstreamPath,
		fetchSem:    make(chan struct{}, 1),
	}
	repo.fetchSem <- struct{}{}
	assert.NoError(t, repo.Clone(t.Context()))
	localRefs, err := repo.GetLocalRefs(t.Context())
	assert.NoError(t, err)
	var headRef, localSHA string
	for ref, sha := range localRefs {
		if strings.HasPrefix(ref, "refs/heads/") {
			headRef, localSHA = ref, sha
			break
		}
	}
	assert.NotEqual(t, "", headRef)

	realGit, err := exec.LookPath("git")
	assert.NoError(t, err)
	binDir := t.TempDir()
	claim := filepath.Join(binDir, "claim")
	staleStarted := filepath.Join(binDir, "stale-started")
	releaseStale := filepath.Join(binDir, "release-stale")
	script := fmt.Sprintf(`#!/bin/sh
if echo " $* " | grep -q ' ls-remote '; then
  if mkdir %q 2>/dev/null; then
    touch %q
    while [ ! -e %q ]; do sleep 0.01; done
    printf 'ffffffffffffffffffffffffffffffffffffffff\t%s\n'
  else
    printf '%s\t%s\n'
  fi
  exit 0
fi
exec %q "$@"
`, claim, staleStarted, releaseStale, headRef, localSHA, headRef, realGit)
	assert.NoError(t, os.WriteFile(filepath.Join(binDir, "git"), []byte(script), 0o755))
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	type result struct {
		stale bool
		err   error
	}
	staleResult := make(chan result, 1)
	go func() {
		stale, err := repo.EnsureRefsUpToDate(t.Context())
		staleResult <- result{stale: stale, err: err}
	}()

	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(staleStarted); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("stale ref check did not start")
		}
		time.Sleep(10 * time.Millisecond)
	}

	fresh, err := repo.EnsureRefsUpToDate(t.Context())
	assert.NoError(t, err)
	assert.False(t, fresh)
	repo.metaMu.Lock()
	assert.True(t, repo.refCheckValid)
	repo.metaMu.Unlock()

	assert.NoError(t, os.WriteFile(releaseStale, nil, 0o644))
	got := <-staleResult
	assert.NoError(t, got.err)
	assert.True(t, got.stale)
	repo.metaMu.Lock()
	defer repo.metaMu.Unlock()
	assert.False(t, repo.refCheckValid)
}

// TestMirrorConfigAllowsUnreachableSHA verifies upload-pack serves ODB objects unreachable from any ref.
//
// A force-push can orphan a commit this way.
func TestMirrorConfigAllowsUnreachableSHA(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not found in PATH")
	}

	tmpDir := t.TempDir()
	workDir := filepath.Join(tmpDir, "work")
	upstreamDir := filepath.Join(tmpDir, "upstream.git")
	mirrorDir := filepath.Join(tmpDir, "mirror.git")

	// Create upstream repo with an initial commit.
	run := func(args ...string) {
		t.Helper()
		cmd := exec.Command(args[0], args[1:]...)
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test", "GIT_AUTHOR_EMAIL=test@test.com",
			"GIT_COMMITTER_NAME=Test", "GIT_COMMITTER_EMAIL=test@test.com",
		)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%v: %v\n%s", args, err, out)
		}
	}

	run("git", "init", "--bare", upstreamDir)
	run("git", "clone", upstreamDir, workDir)
	assert.NoError(t, os.WriteFile(filepath.Join(workDir, "f.txt"), []byte("v1"), 0o644))
	run("git", "-C", workDir, "add", ".")
	run("git", "-C", workDir, "commit", "-m", "initial")
	run("git", "-C", workDir, "push", "origin", "HEAD:main")

	// Record the SHA that will become orphaned.
	out, err := exec.Command("git", "-C", workDir, "rev-parse", "HEAD").CombinedOutput()
	assert.NoError(t, err)
	orphanedSHA := strings.TrimSpace(string(out))

	// Mirror-clone and apply the cachew mirror config.
	run("git", "clone", "--mirror", upstreamDir, mirrorDir)
	assert.NoError(t, configureMirror(context.Background(), mirrorDir, 1))

	// Force-push a new root commit to upstream, then fetch into mirror.
	run("git", "-C", workDir, "checkout", "--orphan", "newroot")
	assert.NoError(t, os.WriteFile(filepath.Join(workDir, "f.txt"), []byte("v2"), 0o644))
	run("git", "-C", workDir, "add", ".")
	run("git", "-C", workDir, "commit", "-m", "replacement")
	run("git", "-C", workDir, "push", "--force", "origin", "newroot:main")
	run("git", "-C", mirrorDir, "fetch", "--prune")

	// Sanity: orphaned SHA exists in ODB but is unreachable.
	assert.NoError(t, exec.Command("git", "-C", mirrorDir, "cat-file", "-e", orphanedSHA).Run())
	branchOut, _ := exec.Command("git", "-C", mirrorDir, "branch", "--contains", orphanedSHA).CombinedOutput()
	assert.Equal(t, "", strings.TrimSpace(string(branchOut)))

	// Key assertion: this fails with allowReachableSHA1InWant and passes with allowAnySHA1InWant.
	cmd := exec.Command("git", "-C", mirrorDir, "upload-pack", "--strict", ".")
	cmd.Stdin = strings.NewReader(
		fmt.Sprintf("0032want %s\n00000009done\n", orphanedSHA),
	)
	uploadOut, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("upload-pack rejected unreachable SHA (mirror config should allow it):\n%s", uploadOut)
	}
}

func TestRepositoryRequestPathNotBlockedByLongReadLock(t *testing.T) {
	config := testRepoConfig()
	config.RefCheckInterval = time.Hour
	repo := &Repository{
		state:         StateReady,
		config:        config,
		path:          t.TempDir(),
		upstreamURL:   "https://example.test/org/repo",
		fetchSem:      make(chan struct{}, 1),
		refCheckValid: true,
		lastRefCheck:  time.Now(),
	}
	repo.fetchSem <- struct{}{}

	held := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	go func() {
		_ = repo.WithReadLock(func() error {
			close(held)
			<-release
			return nil
		})
	}()
	<-held

	done := make(chan struct{})
	go func() {
		defer close(done)
		stale, err := repo.EnsureRefsUpToDate(t.Context())
		assert.NoError(t, err)
		assert.False(t, stale)
		repo.setLastFetch(time.Now())
		assert.False(t, repo.NeedsFetch(time.Hour))
		assert.Equal(t, StateReady, repo.State())
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("request-path bookkeeping blocked behind a held read lock")
	}
}
