// Package gitclone manages git clones with lifecycle control, concurrency limits, and large repository optimizations.
package gitclone

import (
	"bufio"
	"context"
	"os"
	"os/exec"
	"strings"

	"github.com/alecthomas/errors"
)

// Command lines are visible to other processes, so the helper reads the token from the environment.
const (
	tokenEnvVar           = "CACHEW_GIT_TOKEN"
	tokenCredentialHelper = `!f() { test "$1" = get && echo username=x-access-token && printf 'password=%s\n' "$` + tokenEnvVar + `"; }; f`
)

// GitCommand returns a Git subprocess with repository hooks disabled.
func (r *Repository) GitCommand(ctx context.Context, args ...string) (*exec.Cmd, error) {
	repoURL := r.upstreamURL
	var token string
	if r.credentialProvider != nil && strings.Contains(repoURL, "github.com") {
		var err error
		token, err = r.credentialProvider.GetTokenForURL(ctx, repoURL)
		// If error getting token, fall back to original URL (system credentials)
		if err != nil {
			token = ""
		}
	}

	configArgs, err := getInsteadOfDisableArgsForURL(ctx, repoURL)
	if err != nil {
		return nil, errors.Wrap(err, "get insteadOf disable args")
	}

	// Cache operations do not need hooks, and enforcing this at execution prevents restored hook files from running.
	allArgs := []string{"-c", "core.hooksPath=" + os.DevNull}
	if len(configArgs) > 0 {
		allArgs = append(allArgs, configArgs...)
	}

	// A credential helper makes every git operation authenticate with the GitHub App token.
	if token != "" {
		allArgs = append(allArgs, "-c", "credential.helper="+tokenCredentialHelper)
	}

	allArgs = append(allArgs, args...)

	cmd := exec.CommandContext(ctx, "git", allArgs...)
	if token != "" {
		cmd.Env = append(os.Environ(), tokenEnvVar+"="+token)
	}
	return cmd, nil
}

func getInsteadOfDisableArgsForURL(ctx context.Context, targetURL string) ([]string, error) {
	if targetURL == "" {
		return nil, nil
	}

	cmd := exec.CommandContext(ctx, "git", "config", "--get-regexp", "^url\\..*\\.(insteadof|pushinsteadof)$")
	output, err := cmd.CombinedOutput()
	if err != nil {
		return []string{}, nil //nolint:nilerr
	}

	var args []string
	scanner := bufio.NewScanner(strings.NewReader(string(output)))
	for scanner.Scan() {
		line := scanner.Text()
		parts := strings.Fields(line)
		if len(parts) >= 2 {
			configKey := parts[0]
			pattern := parts[1]

			if strings.HasPrefix(targetURL, pattern) {
				args = append(args, "-c", configKey+"=")
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, errors.Wrap(err, "scan insteadOf output")
	}

	return args, nil
}

// ParseGitRefs parses "<sha> <ref>" lines, as printed by ls-remote and show-ref, into a map of ref name to SHA.
func ParseGitRefs(output []byte) map[string]string {
	refs := make(map[string]string)
	scanner := bufio.NewScanner(strings.NewReader(string(output)))
	for scanner.Scan() {
		line := scanner.Text()
		parts := strings.Fields(line)
		if len(parts) >= 2 {
			sha := parts[0]
			ref := parts[1]
			refs[ref] = sha
		}
	}
	return refs
}
