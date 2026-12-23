package gitclone

import (
	"context"
	"io/fs"
	"maps"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/alecthomas/errors"
	"golang.org/x/sync/singleflight"

	"github.com/block/cachew/internal/logging"
)

// State is a Repository's position in the mirror clone lifecycle.
type State int

var errUnsafeMirrorMetadata = errors.New("unsafe mirror metadata")

// Repository lifecycle states.
const (
	StateEmpty   State = iota // Not cloned yet
	StateCloning              // Clone in progress
	StateReady                // Ready to use
)

// cloneTempPrefix prefixes the temporary clone directory that is renamed into place once complete.
//
// Interrupted clones can leave these behind, so DiscoverExisting skips and removes them on startup.
const cloneTempPrefix = ".clone-"

func (s State) String() string {
	switch s {
	case StateEmpty:
		return "empty"
	case StateCloning:
		return "cloning"
	case StateReady:
		return "ready"
	default:
		return "unknown"
	}
}

// GitTuningConfig holds git HTTP transfer settings applied to clone and fetch commands.
type GitTuningConfig struct {
	PostBuffer    int           // http.postBuffer size in bytes
	LowSpeedLimit int           // http.lowSpeedLimit in bytes/sec
	LowSpeedTime  time.Duration // http.lowSpeedTime
}

// DefaultGitTuningConfig returns the tuning used for clones and fetches.
func DefaultGitTuningConfig() GitTuningConfig {
	return GitTuningConfig{
		PostBuffer:    524288000, // 500MB buffer
		LowSpeedLimit: 1000,      // 1KB/s minimum speed
		LowSpeedTime:  60 * time.Second,
	}
}

// Config configures the git mirror Manager.
type Config struct {
	MirrorRoot       string        `hcl:"mirror-root,optional" help:"Directory to store git clones." default:"${CACHEW_STATE}/git-mirrors"`
	FetchInterval    time.Duration `hcl:"fetch-interval,optional" help:"How often to fetch from upstream in minutes." default:"15m"`
	RefCheckInterval time.Duration `hcl:"ref-check-interval,optional" help:"How long to cache ref checks." default:"10s"`
	Maintenance      bool          `hcl:"maintenance,optional" help:"Enable git maintenance scheduling for mirror repos." default:"false"`
	PackThreads      int           `hcl:"pack-threads,optional" help:"Threads for git pack operations (0 = all CPU cores)." default:"0"`
	CloneTimeout     time.Duration `hcl:"clone-timeout,optional" help:"Upper bound for 'git clone --mirror'. Generous by default since large repos can take 30+ minutes." default:"1h"`
	FetchTimeout     time.Duration `hcl:"fetch-timeout,optional" help:"Upper bound for 'git fetch' so a slow upstream cannot block the fetch path indefinitely." default:"5m"`
	LsRemoteTimeout  time.Duration `hcl:"ls-remote-timeout,optional" help:"Upper bound for 'git ls-remote' so a slow upstream cannot block the request path indefinitely." default:"1m"`
	RepackTimeout    time.Duration `hcl:"repack-timeout,optional" help:"Upper bound for 'git repack' so a slow repack on a large repository cannot block the scheduler queue indefinitely." default:"10m"`
	RepackThreads    int           `hcl:"repack-threads,optional" help:"Threads for git repack operations. Limits memory since windowMemory and deltaCacheSize are per-thread. 0 = pack-threads." default:"4"`
}

// CredentialProvider provides credentials for git operations.
type CredentialProvider interface {
	GetTokenForURL(ctx context.Context, url string) (string, error)
}

// CredentialProviderProvider lazily constructs the CredentialProvider when the Manager is first created.
type CredentialProviderProvider func() (CredentialProvider, error)

// Repository is a local bare mirror of one upstream repository, tracking its clone state and fetch history.
type Repository struct {
	// mu guards state.
	//
	// It is read-held for minutes during snapshot generation; a queued writer would park every new reader behind it.
	mu          sync.RWMutex
	config      Config
	state       State
	path        string
	upstreamURL string
	refChecks   singleflight.Group
	// metaMu guards per-request/per-fetch bookkeeping so it never writes mu.
	metaMu        sync.Mutex
	lastFetch     time.Time
	lastRefCheck  time.Time
	refCheckValid bool
	// unsatisfiable records when upstream last could not satisfy an EnsureRefs entry, so repeats skip the round trip.
	unsatisfiable      map[string]time.Time
	fetchSem           chan struct{}
	credentialProvider CredentialProvider
}

// Manager owns the git mirrors under Config.MirrorRoot, keyed by upstream URL.
type Manager struct {
	config             Config
	gitTuningConfig    GitTuningConfig
	clonesMu           sync.RWMutex
	clones             map[string]*Repository
	credentialProvider CredentialProvider
}

// ManagerProvider is a function that lazily creates a singleton Manager.
type ManagerProvider func() (*Manager, error)

// NewManagerProvider returns a ManagerProvider that builds the Manager and its credential provider on first call.
func NewManagerProvider(ctx context.Context, config Config, credentialProviderProvider CredentialProviderProvider) ManagerProvider {
	return sync.OnceValues(func() (*Manager, error) {
		var credentialProvider CredentialProvider
		if credentialProviderProvider != nil {
			var err error
			credentialProvider, err = credentialProviderProvider()
			if err != nil {
				return nil, errors.WithStack(err)
			}
		}
		return NewManager(ctx, config, credentialProvider)
	})
}

// NewManager creates a Manager, filling unset Config durations and thread counts with defaults.
func NewManager(ctx context.Context, config Config, credentialProvider CredentialProvider) (*Manager, error) {
	if config.MirrorRoot == "" {
		return nil, errors.New("mirror-root is required")
	}

	if config.FetchInterval == 0 {
		config.FetchInterval = 15 * time.Minute
	}

	if config.RefCheckInterval == 0 {
		config.RefCheckInterval = 10 * time.Second
	}

	if config.PackThreads <= 0 {
		config.PackThreads = runtime.GOMAXPROCS(0)
	}

	if config.CloneTimeout == 0 {
		config.CloneTimeout = 1 * time.Hour
	}

	if config.FetchTimeout == 0 {
		config.FetchTimeout = 5 * time.Minute
	}

	if config.LsRemoteTimeout == 0 {
		config.LsRemoteTimeout = 60 * time.Second
	}

	if config.RepackTimeout == 0 {
		config.RepackTimeout = 10 * time.Minute
	}

	if err := os.MkdirAll(config.MirrorRoot, 0o750); err != nil {
		return nil, errors.Wrap(err, "create root directory")
	}

	if config.Maintenance {
		if err := startMaintenance(ctx); err != nil {
			logging.FromContext(ctx).WarnContext(ctx, "Failed to start git maintenance scheduler", "error", err)
		}
	}

	logging.FromContext(ctx).InfoContext(ctx, "Git clone manager initialised", "mirror_root", config.MirrorRoot,
		"fetch_interval", config.FetchInterval, "ref_check_interval", config.RefCheckInterval)

	return &Manager{
		config:             config,
		gitTuningConfig:    DefaultGitTuningConfig(),
		clones:             make(map[string]*Repository),
		credentialProvider: credentialProvider,
	}, nil
}

// Config returns the Manager's configuration with defaults applied.
func (m *Manager) Config() Config {
	return m.config
}

// GetOrCreate returns the Repository for upstreamURL, registering it on first use.
//
// An existing mirror on disk is sanitized and marked ready; one with unsafe metadata is removed so it is re-cloned.
func (m *Manager) GetOrCreate(ctx context.Context, upstreamURL string) (*Repository, error) {
	m.clonesMu.RLock()
	repo, exists := m.clones[upstreamURL]
	m.clonesMu.RUnlock()

	if exists {
		return repo, nil
	}

	m.clonesMu.Lock()
	defer m.clonesMu.Unlock()

	if repo, exists = m.clones[upstreamURL]; exists {
		return repo, nil
	}

	clonePath, err := m.clonePathForURL(upstreamURL)
	if err != nil {
		return nil, err
	}

	repo = &Repository{
		state:              StateEmpty,
		config:             m.config,
		path:               clonePath,
		upstreamURL:        upstreamURL,
		fetchSem:           make(chan struct{}, 1),
		credentialProvider: m.credentialProvider,
	}

	headFile := filepath.Join(clonePath, "HEAD")
	if _, err := os.Lstat(headFile); err == nil {
		// Mirrors can survive from an older process or cache restore, so they must cross the same trust boundary as new restores.
		if err := resetMirrorMetadata(ctx, clonePath, repo.upstreamURL); err != nil {
			if !errors.Is(err, errUnsafeMirrorMetadata) {
				return nil, errors.Wrap(err, "sanitize existing mirror")
			}
			if removeErr := os.RemoveAll(clonePath); removeErr != nil {
				return nil, errors.Join(errors.Wrap(err, "sanitize existing mirror"),
					errors.Wrap(removeErr, "remove unsafe existing mirror"))
			}
		} else if err := repo.configureMirror(ctx, clonePath); err != nil {
			return nil, errors.Wrap(err, "configure existing mirror")
		} else {
			repo.state = StateReady
		}
	}

	repo.fetchSem <- struct{}{}

	m.clones[upstreamURL] = repo
	return repo, nil
}

// Get returns the registered Repository for upstreamURL, or nil if none exists.
func (m *Manager) Get(upstreamURL string) *Repository {
	m.clonesMu.RLock()
	defer m.clonesMu.RUnlock()
	return m.clones[upstreamURL]
}

// DiscoverExisting registers mirrors already under MirrorRoot and returns those that are ready.
//
// It also removes temporary clone directories left by interrupted clones.
func (m *Manager) DiscoverExisting(ctx context.Context) ([]*Repository, error) {
	var discovered []*Repository
	err := filepath.Walk(m.config.MirrorRoot, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}

		if !info.IsDir() {
			return nil
		}

		if strings.HasPrefix(info.Name(), cloneTempPrefix) {
			logging.FromContext(ctx).InfoContext(ctx, "Removing leftover clone temp dir", "path", path)
			if rmErr := os.RemoveAll(path); rmErr != nil {
				return errors.Wrapf(rmErr, "remove leftover clone temp dir %s", path)
			}
			return fs.SkipDir
		}

		headPath := filepath.Join(path, "HEAD")
		if _, statErr := os.Stat(headPath); statErr != nil {
			if errors.Is(statErr, os.ErrNotExist) {
				return nil
			}
			return errors.Wrap(statErr, "stat HEAD file")
		}

		relPath, err := filepath.Rel(m.config.MirrorRoot, path)
		if err != nil {
			return errors.Wrap(err, "get relative path")
		}

		urlPath := filepath.ToSlash(relPath)

		host, repoPath, found := strings.Cut(urlPath, "/")
		if !found {
			return nil
		}
		upstreamURL := "https://" + host + "/" + repoPath

		repo, err := m.GetOrCreate(ctx, upstreamURL)
		if err != nil {
			return errors.Wrapf(err, "discover mirror for %s", upstreamURL)
		}
		if repo.State() == StateReady {
			discovered = append(discovered, repo)
		}

		return fs.SkipDir
	})

	if err != nil {
		return nil, errors.Wrap(err, "walk root directory")
	}

	return discovered, nil
}

// RepoPathFromURL extracts a normalised "host/path" from an upstream Git URL, stripping any ".git" suffix.
func RepoPathFromURL(upstreamURL string) (string, error) {
	parsed, err := url.Parse(upstreamURL)
	if err != nil {
		return "", errors.Wrap(err, "parse upstream URL")
	}
	if parsed.Scheme != "https" || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" ||
		parsed.Fragment != "" || strings.ContainsAny(parsed.Host, `/\`) {
		return "", errors.Errorf("unsupported upstream URL %q", upstreamURL)
	}
	repoPath := strings.TrimSuffix(strings.TrimSuffix(strings.TrimPrefix(parsed.Path, "/"), "/"), ".git")
	if repoPath == "" {
		return "", errors.Errorf("upstream URL %q has no repository path", upstreamURL)
	}
	for segment := range strings.SplitSeq(repoPath, "/") {
		if segment == "" || segment == "." || segment == ".." || strings.Contains(segment, `\`) {
			return "", errors.Errorf("unsupported upstream URL path %q", parsed.Path)
		}
	}
	repoPath = filepath.Join(parsed.Host, filepath.FromSlash(repoPath))
	if !filepath.IsLocal(repoPath) {
		return "", errors.Errorf("upstream URL path %q is not local", parsed.Path)
	}
	return repoPath, nil
}

func (m *Manager) clonePathForURL(upstreamURL string) (string, error) {
	repoPath, err := RepoPathFromURL(upstreamURL)
	if err != nil {
		return "", err
	}
	return filepath.Join(m.config.MirrorRoot, repoPath), nil
}

// State returns the repository's current lifecycle state.
func (r *Repository) State() State {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.state
}

// Path returns the filesystem path of the bare mirror.
func (r *Repository) Path() string {
	return r.path
}

// UpstreamURL returns the upstream URL the mirror tracks.
func (r *Repository) UpstreamURL() string {
	return r.upstreamURL
}

// LastFetch returns when the mirror last completed a clone or fetch, or the zero time if never.
func (r *Repository) LastFetch() time.Time {
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	return r.lastFetch
}

func (r *Repository) setLastFetch(at time.Time) {
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	r.lastFetch = at
}

// NeedsFetch reports whether at least fetchInterval has passed since LastFetch.
func (r *Repository) NeedsFetch(fetchInterval time.Duration) bool {
	return time.Since(r.LastFetch()) >= fetchInterval
}

// WithReadLock runs fn while holding the state read lock, blocking state transitions such as ResetToEmpty.
func (r *Repository) WithReadLock(fn func() error) error {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return fn()
}

// WithReadLockReturn is WithReadLock for a function that returns a value.
func WithReadLockReturn[T any](repo *Repository, fn func() (T, error)) (T, error) {
	repo.mu.RLock()
	defer repo.mu.RUnlock()
	return fn()
}

// ResetToEmpty transitions the repository back to StateEmpty so TryStartCloning can re-attempt the clone.
//
// Use it when a restored snapshot is corrupt or empty and must be replaced with a fresh clone.
func (r *Repository) ResetToEmpty() {
	r.mu.Lock()
	r.state = StateEmpty
	r.mu.Unlock()
	r.setLastFetch(time.Time{})
}

// TryStartCloning atomically transitions the repository from StateEmpty to StateCloning.
//
// It returns true if this goroutine won the transition and should proceed with the clone or restore.
func (r *Repository) TryStartCloning() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.state != StateEmpty {
		return false
	}
	r.state = StateCloning
	return true
}

// WithFetchExclusion runs fn while holding the fetch semaphore, preventing concurrent git fetches.
//
// Use it for operations like tar that read the repository non-atomically and need a consistent view.
func (r *Repository) WithFetchExclusion(ctx context.Context, fn func() error) error {
	select {
	case <-r.fetchSem:
		defer func() { r.fetchSem <- struct{}{} }()
		return fn()
	case <-ctx.Done():
		return errors.Wrap(ctx.Err(), "context cancelled waiting for fetch exclusion")
	}
}

// ConfigureMirror sanitizes and configures a git directory at repoPath as a mirror.
func (r *Repository) ConfigureMirror(ctx context.Context, repoPath string) error {
	if err := resetMirrorMetadata(ctx, repoPath, r.upstreamURL); err != nil {
		return errors.Wrap(err, "reset mirror metadata")
	}
	return r.configureMirror(ctx, repoPath)
}

func (r *Repository) configureMirror(ctx context.Context, repoPath string) error {
	if err := configureMirror(ctx, repoPath, r.config.PackThreads); err != nil {
		return errors.Wrap(err, "configure mirror")
	}
	if r.config.Maintenance {
		if err := registerMaintenance(ctx, repoPath); err != nil {
			return errors.Wrap(err, "register maintenance")
		}
	}
	return nil
}

func resetMirrorMetadata(ctx context.Context, repoPath, upstreamURL string) error {
	configPath := filepath.Join(repoPath, "config")
	info, err := os.Lstat(configPath)
	if err != nil {
		return errors.Wrap(err, "stat mirror config")
	}
	if !info.Mode().IsRegular() {
		return errors.Wrap(errUnsafeMirrorMetadata, "mirror config is not a regular file")
	}
	// Cached metadata can invoke commands; retain only storage features needed to read objects, then rebuild trusted settings.
	configValues, err := mirrorConfigValues(ctx, configPath)
	if err != nil {
		return err
	}
	objectFormat := configValues["extensions.objectformat"]
	if objectFormat != "" && objectFormat != "sha1" && objectFormat != "sha256" {
		return errors.Wrapf(errUnsafeMirrorMetadata, "unsupported mirror object format %q", objectFormat)
	}
	refStorage := configValues["extensions.refstorage"]
	if refStorage != "" && refStorage != "files" && refStorage != "reftable" {
		return errors.Wrapf(errUnsafeMirrorMetadata, "unsupported mirror ref storage %q", refStorage)
	}
	// Cleanup must not resolve through a cached symlink and remove files outside the mirror.
	if err := filepath.WalkDir(repoPath, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.Type()&os.ModeSymlink != 0 || (!entry.IsDir() && !entry.Type().IsRegular()) {
			return errors.Wrapf(errUnsafeMirrorMetadata, "unsafe mirror entry %s", path)
		}
		return nil
	}); err != nil {
		return errors.Wrap(err, "validate mirror entries")
	}

	repositoryFormat := "0"
	if objectFormat != "" || refStorage != "" {
		repositoryFormat = "1"
	}
	escapedRemoteURL, err := gitConfigValue(upstreamURL)
	if err != nil {
		return err
	}
	config := "[core]\n\trepositoryformatversion = " + repositoryFormat + "\n\tfilemode = true\n\tbare = true\n" +
		"[remote \"origin\"]\n\turl = " + escapedRemoteURL + "\n\tfetch = +refs/*:refs/*\n\tmirror = true\n"
	if objectFormat != "" || refStorage != "" {
		config += "[extensions]\n"
	}
	if objectFormat != "" {
		config += "\tobjectFormat = " + objectFormat + "\n"
	}
	if refStorage != "" {
		config += "\trefStorage = " + refStorage + "\n"
	}
	configFile, err := os.CreateTemp(repoPath, ".cachew-config-*")
	if err != nil {
		return errors.Wrap(err, "create temporary mirror config")
	}
	configTempPath := configFile.Name()
	defer os.Remove(configTempPath) //nolint:errcheck // best-effort cleanup on failure
	if _, err := configFile.WriteString(config); err != nil {
		_ = configFile.Close()
		return errors.Wrap(err, "write temporary mirror config")
	}
	if err := configFile.Close(); err != nil {
		return errors.Wrap(err, "close temporary mirror config")
	}

	// Git interprets these paths as configuration, hooks, or object-store indirection rather than inert cached data.
	for _, path := range []string{
		filepath.Join(repoPath, ".git"),
		filepath.Join(repoPath, ".lfsconfig"),
		filepath.Join(repoPath, "commondir"),
		filepath.Join(repoPath, "config.worktree"),
		filepath.Join(repoPath, "hooks"),
		filepath.Join(repoPath, "index"),
		filepath.Join(repoPath, "objects", "info", "alternates"),
		filepath.Join(repoPath, "objects", "info", "http-alternates"),
		filepath.Join(repoPath, "modules"),
		filepath.Join(repoPath, "worktrees"),
	} {
		if err := os.RemoveAll(path); err != nil {
			return errors.Wrapf(err, "remove unsafe mirror metadata %s", path)
		}
	}
	// #nosec G703 - both paths are created within the validated mirror directory
	if err := os.Rename(configTempPath, configPath); err != nil {
		return errors.Wrap(err, "replace mirror config")
	}
	return nil
}

func gitConfigValue(value string) (string, error) {
	if strings.ContainsAny(value, "\x00\r\n") {
		return "", errors.New("mirror origin contains a control character")
	}
	value = strings.ReplaceAll(strings.ReplaceAll(value, `\`, `\\`), `"`, `\"`)
	return `"` + value + `"`, nil
}

func mirrorConfigValues(ctx context.Context, configPath string) (map[string]string, error) {
	cmd := exec.CommandContext(ctx, "git", "config", "--file", configPath, "--no-includes", "--null", "--list") // #nosec G204
	output, err := cmd.CombinedOutput()
	if err != nil {
		return nil, errors.Wrapf(err, "read mirror config: %s", string(output))
	}
	values := map[string]string{}
	for entry := range strings.SplitSeq(string(output), "\x00") {
		key, value, ok := strings.Cut(entry, "\n")
		if ok {
			values[strings.ToLower(key)] = value
		}
	}
	return values, nil
}

// MarkReady transitions the repository to StateReady, so requests are served from the local mirror.
func (r *Repository) MarkReady() {
	r.mu.Lock()
	r.state = StateReady
	r.mu.Unlock()
	r.setLastFetch(time.Now())
}

// Clone starts one mirror clone. Other callers wait for the result.
func (r *Repository) Clone(ctx context.Context) error {
	return r.clone(ctx, 0)
}

// CloneWithWaitTimeout limits how long a caller waits for another clone.
//
// The limit does not apply to the caller that starts the clone.
func (r *Repository) CloneWithWaitTimeout(ctx context.Context, waitTimeout time.Duration) error {
	return r.clone(ctx, waitTimeout)
}

func (r *Repository) clone(ctx context.Context, waitTimeout time.Duration) error {
	if r.TryStartCloning() {
		return r.CloneClaimed(ctx)
	}
	if waitTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, waitTimeout)
		defer cancel()
	}

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		switch r.State() {
		case StateReady:
			return nil
		case StateEmpty:
			return errors.New("repository clone did not complete")
		case StateCloning:
		}
		select {
		case <-ctx.Done():
			return errors.Wrap(ctx.Err(), "wait for repository clone")
		case <-ticker.C:
		}
	}
}

// CloneClaimed requires the caller to acquire ownership with TryStartCloning first.
func (r *Repository) CloneClaimed(ctx context.Context) error {
	r.mu.Lock()
	if r.state == StateReady {
		r.mu.Unlock()
		return nil
	}
	if r.state != StateCloning {
		r.mu.Unlock()
		return errors.New("repository clone was not claimed")
	}
	r.mu.Unlock()

	err := r.executeClone(ctx)

	r.mu.Lock()
	if err != nil {
		r.state = StateEmpty
		r.mu.Unlock()
		return err
	}

	r.state = StateReady
	r.mu.Unlock()
	r.setLastFetch(time.Now())
	return nil
}

// mirrorConfigSettings returns git config pairs applied to mirror clones to optimise upload-pack serving.
func mirrorConfigSettings(packThreads int) [][2]string {
	//nolint:goconst // Literal values keep the git config table readable.
	return [][2]string{
		// Protocol
		{"protocol.version", "2"},
		{"uploadpack.allowFilter", "true"},
		{"uploadpack.allowAnySHA1InWant", "true"},
		// Bitmaps
		{"repack.writeBitmaps", "true"},
		{"pack.useBitmaps", "true"},
		{"pack.useBitmapBoundaryTraversal", "true"},
		// Commit graph
		{"core.commitGraph", "true"},
		{"gc.writeCommitGraph", "true"},
		{"fetch.writeCommitGraph", "true"},
		// Multi-pack-index
		{"core.multiPackIndex", "true"},
		// Keep fetched objects as packs
		{"transfer.unpackLimit", "1"},
		{"fetch.unpackLimit", "1"},
		// Disable auto GC
		{"gc.auto", "0"},
		// Pack performance
		{"pack.threads", strconv.Itoa(packThreads)},
		{"pack.deltaCacheSize", "512m"},
		{"pack.windowMemory", "1g"},
		// LFS fetches are I/O-bound; the git-lfs default of 8 is too low.
		//
		// git-lfs/git-lfs#6241 (unreleased) raises the default to 3×NCPU.
		{"lfs.concurrenttransfers", "100"},
	}
}

func registerMaintenance(ctx context.Context, repoPath string) error {
	// #nosec G204 - repoPath is controlled by us
	cmd := exec.CommandContext(ctx, "git", "-C", repoPath, "config", "maintenance.strategy", "incremental")
	if output, err := cmd.CombinedOutput(); err != nil {
		return errors.Wrapf(err, "set maintenance.strategy: %s", string(output))
	}
	// #nosec G204 - repoPath is controlled by us
	cmd = exec.CommandContext(ctx, "git", "-C", repoPath, "maintenance", "register")
	if output, err := cmd.CombinedOutput(); err != nil {
		return errors.Wrapf(err, "maintenance register: %s", string(output))
	}
	return nil
}

func startMaintenance(ctx context.Context) error {
	cmd := exec.CommandContext(ctx, "git", "maintenance", "start")
	if output, err := cmd.CombinedOutput(); err != nil {
		return errors.Wrapf(err, "maintenance start: %s", string(output))
	}
	return nil
}

func configureMirror(ctx context.Context, repoPath string, packThreads int) error {
	for _, kv := range mirrorConfigSettings(packThreads) {
		// #nosec G204 - repoPath and config values are controlled by us
		cmd := exec.CommandContext(ctx, "git", "-C", repoPath, "config", kv[0], kv[1])
		output, err := cmd.CombinedOutput()
		if err != nil {
			return errors.Wrapf(err, "configure %s: %s", kv[0], string(output))
		}
	}
	return nil
}

func (r *Repository) executeClone(ctx context.Context) error {
	parentDir := filepath.Dir(r.path)
	if err := os.MkdirAll(parentDir, 0o750); err != nil {
		return errors.Wrap(err, "create clone directory")
	}

	tmpDir, err := os.MkdirTemp(parentDir, cloneTempPrefix+"*")
	if err != nil {
		return errors.Wrap(err, "create temp clone directory")
	}
	defer os.RemoveAll(tmpDir) //nolint:errcheck // best-effort cleanup on failure

	// Clone into a known subdirectory of tmpDir so it can be renamed atomically afterwards.
	cloneDest := filepath.Join(tmpDir, "repo")

	cloneCtx, cancel := context.WithTimeout(ctx, r.config.CloneTimeout)
	defer cancel()

	config := DefaultGitTuningConfig()
	// lowSpeedLimit is intentionally omitted; cloneTimeout is the overall safety net instead.
	//
	// Server-side pack computation for large initial clones can run for minutes at near-zero transfer rate.
	// #nosec G204 - r.upstreamURL and cloneDest are controlled by us
	args := []string{
		"clone", "--mirror",
		"-c", "http.postBuffer=" + strconv.Itoa(config.PostBuffer),
		r.upstreamURL, cloneDest,
	}

	cmd, err := r.GitCommand(cloneCtx, args...)
	if err != nil {
		return errors.Wrap(err, "create git command")
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	output, err := cmd.CombinedOutput()
	if err != nil {
		return errors.Wrapf(err, "git clone --mirror: %s", string(output))
	}

	if err := r.ConfigureMirror(ctx, cloneDest); err != nil {
		return errors.WithStack(err)
	}

	if err := os.Rename(cloneDest, r.path); err != nil {
		return errors.Wrap(err, "move clone into place")
	}
	return nil
}

// Fetch fetches from upstream with Config.FetchTimeout.
//
// If another fetch holds the semaphore and completes first, Fetch returns nil without fetching again.
func (r *Repository) Fetch(ctx context.Context) error {
	return r.FetchWithTimeout(ctx, r.config.FetchTimeout)
}

// FetchWithTimeout fetches from upstream with a configurable timeout.
//
// Use it for catch-up fetches after snapshot restore, where the delta may need longer than Config.FetchTimeout.
func (r *Repository) FetchWithTimeout(ctx context.Context, timeout time.Duration) error {
	return r.fetchInternal(ctx, timeout, true, true)
}

// FetchLenient fetches from upstream with the given timeout but without the low-speed transfer check.
//
// Post-restore catch-up deltas can stall at near-zero transfer rate for minutes while GitHub computes the pack,
// the same reason executeClone omits lowSpeedLimit.
func (r *Repository) FetchLenient(ctx context.Context, timeout time.Duration) error {
	return r.fetchInternal(ctx, timeout, false, true)
}

// FetchVerified fetches from upstream, waiting for the fetch semaphore if another operation holds it.
//
// Unlike Fetch, it never coalesces with the semaphore holder, which may not be fetching (e.g. WithFetchExclusion)
// or may fail, so a nil return guarantees this call ran a successful git fetch.
func (r *Repository) FetchVerified(ctx context.Context) error {
	return r.fetchInternal(ctx, r.config.FetchTimeout, true, false)
}

func (r *Repository) fetchInternal(ctx context.Context, timeout time.Duration, enforceSpeedLimit, coalesce bool) error {
	lastFetch := r.LastFetch()
	select {
	case <-r.fetchSem:
		defer func() {
			r.fetchSem <- struct{}{}
		}()
	case <-ctx.Done():
		return errors.Wrap(ctx.Err(), "context cancelled before acquiring fetch semaphore")
	default:
		select {
		case <-r.fetchSem:
			defer func() {
				r.fetchSem <- struct{}{}
			}()
			if coalesce && r.LastFetch().After(lastFetch) {
				return nil
			}
		case <-ctx.Done():
			return errors.Wrap(ctx.Err(), "context cancelled before acquiring fetch semaphore")
		}
	}

	fetchCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	config := DefaultGitTuningConfig()

	args := []string{
		"-C", r.path,
		"-c", "http.postBuffer=" + strconv.Itoa(config.PostBuffer),
	}
	if enforceSpeedLimit {
		args = append(args,
			"-c", "http.lowSpeedLimit="+strconv.Itoa(config.LowSpeedLimit),
			"-c", "http.lowSpeedTime="+strconv.Itoa(int(config.LowSpeedTime.Seconds())),
		)
	}
	args = append(args, "fetch", "--prune", "--prune-tags")

	cmd, err := r.GitCommand(fetchCtx, args...)
	if err != nil {
		return errors.Wrap(err, "create git command")
	}
	// Run git in its own process group so the whole tree can be killed.
	//
	// Children like git-remote-https inherit the stdout/stderr pipes and would otherwise block CombinedOutput.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	output, err := cmd.CombinedOutput()
	if err != nil {
		return errors.Wrapf(err, "git fetch: %s", string(output))
	}

	r.setLastFetch(time.Now())
	return nil
}

// EnsureRefsUpToDate checks whether the local mirror's refs match upstream.
//
// If refs are stale it returns needsFetch=true so the caller can schedule a background fetch off the request path.
func (r *Repository) EnsureRefsUpToDate(ctx context.Context) (needsFetch bool, err error) {
	r.metaMu.Lock()
	if r.refCheckValid && time.Since(r.lastRefCheck) < r.config.RefCheckInterval {
		r.metaMu.Unlock()
		return false, nil
	}
	r.refCheckValid = false
	r.metaMu.Unlock()

	// Concurrent callers share one check, so it must outlive the caller that started it.
	check := r.refChecks.DoChan("", func() (any, error) { //nolint:lockguard // Group does its own locking
		return r.branchesBehindUpstream(context.WithoutCancel(ctx))
	})
	select {
	case <-ctx.Done():
		return false, errors.Wrap(ctx.Err(), "wait for ref check")
	case result := <-check:
		needsFetch, _ = result.Val.(bool)
		return needsFetch, errors.WithStack(result.Err)
	}
}

func (r *Repository) branchesBehindUpstream(ctx context.Context) (bool, error) {
	localRefs, err := r.showRef(ctx, "--heads")
	if err != nil {
		return false, errors.Wrap(err, "get local refs")
	}

	behind, err := r.behindUpstream(ctx, localRefs, isBranch, "--heads")
	if err != nil {
		return false, err
	}
	if behind {
		r.metaMu.Lock()
		r.refCheckValid = false
		r.metaMu.Unlock()
		return true, nil
	}

	r.metaMu.Lock()
	r.lastRefCheck = time.Now()
	r.refCheckValid = true
	r.metaMu.Unlock()
	return false, nil
}

func (r *Repository) behindUpstream(
	ctx context.Context, localRefs map[string]string, compared func(ref string) bool, lsRemoteFlags ...string,
) (bool, error) {
	lsCtx, cancel := context.WithTimeout(ctx, r.config.LsRemoteTimeout)
	defer cancel()
	upstreamRefs, err := r.GetUpstreamRefs(lsCtx, lsRemoteFlags...)
	if err != nil {
		return false, errors.Wrap(err, "get upstream refs")
	}
	for ref, upstreamSHA := range upstreamRefs {
		if strings.HasSuffix(ref, "^{}") || !compared(ref) {
			continue
		}
		if localSHA, exists := localRefs[ref]; !exists || localSHA != upstreamSHA {
			return true, nil
		}
	}
	return false, nil
}

// EnsureRefs makes the mirror satisfy the caller's refs and commits.
//
// It fetches at most once, and only when upstream has something the mirror lacks.
func (r *Repository) EnsureRefs(
	ctx context.Context, refs map[string]string, commits []string,
) (resolved map[string]string, missingCommits []string, fetched bool, err error) {
	localRefs, err := r.GetLocalRefs(ctx)
	if err != nil {
		return nil, nil, false, errors.Wrap(err, "get local refs")
	}
	entries, missingCommits := r.unsatisfied(ctx, localRefs, refs, commits)

	needsFetch, err := r.ensureNeedsFetch(ctx, localRefs, refs, entries)
	if err != nil {
		return nil, nil, false, err
	}
	if !needsFetch {
		return resolvedRefs(localRefs, refs), missingCommits, false, nil
	}

	if err := r.FetchWithTimeout(ctx, r.config.FetchTimeout); err != nil {
		return nil, nil, false, errors.Wrap(err, "fetch upstream")
	}

	// Invalidate the cached ref-check so the transparent path also re-evaluates after this forced fetch.
	r.metaMu.Lock()
	r.refCheckValid = false
	r.metaMu.Unlock()

	localRefs, err = r.GetLocalRefs(ctx)
	if err != nil {
		return nil, nil, true, errors.Wrap(err, "get local refs after fetch")
	}
	entries, missingCommits = r.unsatisfied(ctx, localRefs, refs, commits)
	r.rememberUnsatisfiable(entries)
	return resolvedRefs(localRefs, refs), missingCommits, true, nil
}

func (r *Repository) ensureNeedsFetch(
	ctx context.Context, localRefs, refs map[string]string, entries []string,
) (bool, error) {
	if pending := r.notKnownUnsatisfiable(entries); len(pending) > 0 {
		behind, err := r.behindUpstream(ctx, localRefs, func(ref string) bool { return strings.HasPrefix(ref, "refs/") })
		if err != nil || behind {
			return behind, err
		}
		r.rememberUnsatisfiable(pending)
		return false, nil
	}
	branches, others := wantsCurrent(localRefs, refs)
	if len(others) > 0 {
		behind, err := r.behindUpstream(ctx, localRefs, func(ref string) bool { return others[ref] })
		if err != nil || behind {
			return behind, err
		}
	}
	if !branches {
		return false, nil
	}
	needsFetch, err := r.EnsureRefsUpToDate(ctx)
	return needsFetch, errors.Wrap(err, "check upstream refs")
}

func wantsCurrent(localRefs, refs map[string]string) (branches bool, others map[string]bool) {
	others = map[string]bool{}
	for ref, wantSHA := range refs {
		if _, ok := localRefs[ref]; !ok || wantSHA != "" {
			continue
		}
		// HEAD follows a branch, so the cached branch check covers it.
		if ref == "HEAD" || isBranch(ref) {
			branches = true
		} else {
			others[ref] = true
		}
	}
	return branches, others
}

func isBranch(ref string) bool {
	return strings.HasPrefix(ref, "refs/heads/")
}

func (r *Repository) unsatisfied(
	ctx context.Context, localRefs, refs map[string]string, commits []string,
) (entries, missingCommits []string) {
	for ref, wantSHA := range refs {
		if !r.refSatisfied(ctx, localRefs, ref, wantSHA) {
			entries = append(entries, "ref "+ref+" "+wantSHA)
		}
	}
	missingCommits = r.missingCommitsLocked(ctx, commits)
	for _, sha := range missingCommits {
		entries = append(entries, "commit "+sha)
	}
	return entries, missingCommits
}

func (r *Repository) refSatisfied(ctx context.Context, localRefs map[string]string, ref, wantSHA string) bool {
	localSHA, ok := localRefs[ref]
	if !ok {
		return false
	}
	if wantSHA == "" || localSHA == wantSHA {
		return true
	}
	// wantSHA comes from the request; anything but hex could be read as a git option.
	if strings.Trim(wantSHA, "0123456789abcdef") != "" {
		return false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	// #nosec G204 - r.path is controlled by us, localSHA comes from git and wantSHA is hex
	cmd := exec.CommandContext(ctx, "git", "-C", r.path, "merge-base", "--is-ancestor", wantSHA, localSHA)
	return cmd.Run() == nil
}

func (r *Repository) notKnownUnsatisfiable(entries []string) []string {
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	var pending []string
	for _, entry := range entries {
		if checked, ok := r.unsatisfiable[entry]; !ok || time.Since(checked) >= r.config.RefCheckInterval {
			pending = append(pending, entry)
		}
	}
	return pending
}

func (r *Repository) rememberUnsatisfiable(entries []string) {
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	if r.unsatisfiable == nil {
		r.unsatisfiable = map[string]time.Time{}
	}
	maps.DeleteFunc(r.unsatisfiable, func(_ string, checked time.Time) bool {
		return time.Since(checked) >= r.config.RefCheckInterval
	})
	now := time.Now()
	for _, entry := range entries {
		r.unsatisfiable[entry] = now
	}
}

// missingCommitsLocked returns the commits that are absent from the local object database.
//
// It takes the repository's read lock to stay consistent with concurrent fetches.
func (r *Repository) missingCommitsLocked(ctx context.Context, commits []string) []string { //nolint:privatedoc // documents a locking requirement
	if len(commits) == 0 {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	var missing []string
	for _, sha := range commits {
		if sha == "" {
			continue
		}
		// #nosec G204 - r.path and sha are controlled by us
		cmd := exec.CommandContext(ctx, "git", "-C", r.path, "cat-file", "-e", sha)
		if err := cmd.Run(); err != nil {
			missing = append(missing, sha)
		}
	}
	return missing
}

func resolvedRefs(localRefs, expect map[string]string) map[string]string {
	if len(expect) == 0 {
		return nil
	}
	out := make(map[string]string, len(expect))
	for ref := range expect {
		out[ref] = localRefs[ref]
	}
	return out
}

// GetLocalRefs returns the SHA of every local mirror ref, including HEAD, matching GetUpstreamRefs.
func (r *Repository) GetLocalRefs(ctx context.Context) (map[string]string, error) {
	return r.showRef(ctx, "--head")
}

func (r *Repository) showRef(ctx context.Context, flag string) (map[string]string, error) {
	var output []byte
	var err error

	r.mu.RLock()
	// #nosec G204 - r.path and flag are controlled by us
	cmd := exec.CommandContext(ctx, "git", "-C", r.path, "show-ref", flag)
	output, err = cmd.CombinedOutput()
	r.mu.RUnlock()

	// show-ref exits 1 with no output when the repository has no refs.
	if exitErr, ok := errors.AsType[*exec.ExitError](err); ok && exitErr.ExitCode() == 1 && len(output) == 0 {
		return map[string]string{}, nil
	}
	if err != nil {
		return nil, errors.Wrapf(err, "git show-ref: %s", output)
	}

	return ParseGitRefs(output), nil
}

// GetUpstreamRefs runs git ls-remote with flags against upstream and returns a map of ref name to SHA.
func (r *Repository) GetUpstreamRefs(ctx context.Context, flags ...string) (map[string]string, error) {
	// #nosec G204 - flags and r.upstreamURL are controlled by us
	cmd, err := r.GitCommand(ctx, append(append([]string{"ls-remote"}, flags...), r.upstreamURL)...)
	if err != nil {
		return nil, errors.Wrap(err, "create git command")
	}
	output, err := cmd.CombinedOutput()
	if err != nil {
		return nil, errors.Wrap(err, "git ls-remote")
	}

	return ParseGitRefs(output), nil
}

// Repack geometrically merges fragmented packs, which is fast in steady state, and rewrites the MIDX and bitmaps.
//
// A failed repack leaves a duplicate of every repacked object, so the next attempt may run for CloneTimeout. A
// marker file under the mirror root records running or unfinished repacks, surviving a process killed mid-repack.
func (r *Repository) Repack(ctx context.Context) error {
	logger := logging.FromContext(ctx)
	logger.InfoContext(ctx, "Geometric repack started", "upstream", r.upstreamURL)

	packDir := filepath.Join(r.path, "objects", "pack")
	// Temp packs older than the longest git timeout belong to killed processes, not a concurrent fetch.
	maxAge := max(r.config.CloneTimeout, r.config.FetchTimeout, r.config.RepackTimeout)
	if err := removeStaleTempPacks(packDir, time.Now().Add(-maxAge)); err != nil {
		return err
	}

	timeout := r.config.RepackTimeout
	if r.RepackPending() && r.config.CloneTimeout > timeout {
		timeout = r.config.CloneTimeout
		logger.WarnContext(ctx, "Extending repack timeout after unfinished repack", "upstream", r.upstreamURL,
			"timeout", timeout)
	}
	markerPath, err := r.repackMarkerPath()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(markerPath), 0o750); err != nil {
		return errors.Wrap(err, "create repack marker directory")
	}
	if err := os.WriteFile(markerPath, nil, 0o600); err != nil {
		return errors.Wrap(err, "write repack marker")
	}
	repackCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	threads := r.config.RepackThreads
	if threads <= 0 {
		threads = r.config.PackThreads
	}

	// Bound memory: the repo config's large pack settings are tuned for serving, and repack can afford to be slower.
	//
	// packKeptObjects stops omitting objects held by a concurrent fetch's .keep pack, which the new MIDX excludes.
	// #nosec G204 - r.path is controlled by us
	cmd := exec.CommandContext(repackCtx, "git", "-C", r.path,
		"-c", "pack.threads="+strconv.Itoa(threads),
		"-c", "pack.windowMemory=256m",
		"-c", "pack.deltaCacheSize=128m",
		"-c", "repack.packKeptObjects=true",
		"repack", "-d", "--geometric=2", "--write-midx", "--write-bitmap-index")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	output, err := cmd.CombinedOutput()
	if err != nil {
		// A killed git repack cannot remove its multi-pack-index.lock, which would block every future repack.
		lockPath := filepath.Join(packDir, "multi-pack-index.lock")
		if rmErr := os.Remove(lockPath); rmErr == nil {
			logger.WarnContext(ctx, "Removed stale multi-pack-index.lock after repack failure", "upstream", r.upstreamURL)
		}
		return errors.Wrapf(err, "git repack: %s", string(output))
	}
	if err := os.Remove(markerPath); err != nil {
		return errors.Wrap(err, "remove repack marker")
	}

	if err := r.packRefs(repackCtx); err != nil {
		return err
	}

	logger.InfoContext(ctx, "Geometric repack completed", "upstream", r.upstreamURL)
	return nil
}

func (r *Repository) packRefs(ctx context.Context) error {
	return r.WithFetchExclusion(ctx, func() error {
		// #nosec G204 - r.path is controlled by us
		cmd := exec.CommandContext(ctx, "git", "-C", r.path, "pack-refs", "--all")
		cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
		if output, err := cmd.CombinedOutput(); err != nil {
			return errors.Wrapf(err, "git pack-refs: %s", string(output))
		}
		return nil
	})
}

// RepackPending reports whether a repack is running or the last one did not finish.
//
// Until a repack succeeds the mirror can hold duplicate packs, so copies of it can be much larger than the repo.
func (r *Repository) RepackPending() bool {
	markerPath, err := r.repackMarkerPath()
	if err != nil {
		return true
	}
	_, err = os.Lstat(markerPath)
	return !errors.Is(err, os.ErrNotExist)
}

// repackMarkerPath returns the repack marker's path, in its own namespace under the mirror root.
//
// There it cannot collide with another mirror, and mirror snapshots never carry it to other replicas.
func (r *Repository) repackMarkerPath() (string, error) { //nolint:privatedoc // explains why
	rel, err := filepath.Rel(r.config.MirrorRoot, r.path)
	if err != nil || !filepath.IsLocal(rel) {
		return "", errors.Errorf("mirror %s is outside mirror root %s", r.path, r.config.MirrorRoot)
	}
	return filepath.Join(r.config.MirrorRoot, ".repack-pending", rel), nil
}

// removeStaleTempPacks removes temporary pack files last modified before cutoff.
//
// Killed pack-objects/index-pack processes leave tmp_*; a repack killed before installing its pack leaves .tmp-*.
func removeStaleTempPacks(packDir string, cutoff time.Time) error {
	entries, err := os.ReadDir(packDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return errors.Wrap(err, "read pack directory")
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || (!strings.HasPrefix(name, "tmp_") && !strings.HasPrefix(name, ".tmp-")) {
			continue
		}
		info, err := entry.Info()
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return errors.Wrapf(err, "stat %s", name)
		}
		if !info.ModTime().Before(cutoff) {
			continue
		}
		if err := os.Remove(filepath.Join(packDir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return errors.Wrapf(err, "remove stale temporary pack %s", name)
		}
	}
	return nil
}

// HasCommit reports whether ref names an object present in the local mirror; any git error counts as absent.
func (r *Repository) HasCommit(ctx context.Context, ref string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()

	// #nosec G204 - r.path and ref are controlled by us
	cmd := exec.CommandContext(ctx, "git", "-C", r.path, "cat-file", "-e", ref)
	err := cmd.Run()
	return err == nil
}

// HasAncestor reports whether ancestor is in the mirror and reachable from descendant.
func (r *Repository) HasAncestor(ctx context.Context, ancestor, descendant string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()

	// #nosec G204 - r.path is controlled by us; callers pass commit SHAs
	cmd := exec.CommandContext(ctx, "git", "-C", r.path, "merge-base", "--is-ancestor", ancestor, descendant)
	return cmd.Run() == nil
}
