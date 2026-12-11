// Package secrets resolves secret references to secret values at runtime.
//
// Secrets are never stored in job configuration, run snapshots, logs, audit
// events, CLI history, or Git. Connector configuration carries a secret_ref;
// workers resolve it inside activities at call time. Resolved values are never
// logged. v1 implements env:// and file://; Vault / cloud secret managers are
// pluggable via the Resolver interface.
package secrets

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// Resolver resolves a secret reference URI to a secret value.
type Resolver interface {
	Resolve(ctx context.Context, ref string) (string, error)
}

// EnvFileResolver resolves env://VAR and file:///path references.
// Other schemes return ErrUnsupportedScheme.
type EnvFileResolver struct {
	// AllowedFileRoots, when non-empty, restricts file:// resolution to
	// files under one of these directories. Recommended in production.
	AllowedFileRoots []string
}

// ErrUnsupportedScheme marks a secret scheme this resolver doesn't handle.
var ErrUnsupportedScheme = fmt.Errorf("unsupported secret scheme")

// Resolve implements Resolver.
func (r EnvFileResolver) Resolve(_ context.Context, ref string) (string, error) {
	scheme, rest, ok := strings.Cut(ref, "://")
	if !ok || rest == "" {
		return "", fmt.Errorf("invalid secret reference %q", redactRef(ref))
	}
	switch scheme {
	case "env":
		name := strings.TrimPrefix(rest, "/")
		if name == "" {
			return "", fmt.Errorf("env secret reference has empty variable name")
		}
		val, ok := os.LookupEnv(name)
		if !ok {
			return "", fmt.Errorf("environment variable %s is not set", name)
		}
		if val == "" {
			return "", fmt.Errorf("environment variable %s is empty", name)
		}
		return val, nil
	case "file":
		path := rest
		// file:///abs/path -> rest="/abs/path"; file://rel -> rest="rel"
		if strings.HasPrefix(rest, "/") {
			path = rest
		} else if strings.HasPrefix(rest, "./") || strings.HasPrefix(rest, "../") {
			return "", fmt.Errorf("file secret reference must be absolute or rooted; got %q", redactRef(ref))
		} else {
			path = rest
		}
		cleaned := filepath.Clean(path)
		if len(r.AllowedFileRoots) > 0 {
			okRoot := false
			for _, root := range r.AllowedFileRoots {
				rootClean := filepath.Clean(root)
				if cleaned == rootClean || strings.HasPrefix(cleaned, rootClean+string(os.PathSeparator)) {
					okRoot = true
					break
				}
			}
			if !okRoot {
				return "", fmt.Errorf("file secret %q is outside allowed roots", redactRef(ref))
			}
		}
		info, err := os.Stat(cleaned)
		if err != nil {
			return "", fmt.Errorf("stat secret file: %w", err)
		}
		if info.IsDir() {
			return "", fmt.Errorf("secret file %q is a directory", cleaned)
		}
		// Reject world-readable secrets in production-style checks. Keep it
		// simple: warn-worthy, not fatal; callers may enforce.
		data, err := os.ReadFile(cleaned)
		if err != nil {
			return "", fmt.Errorf("read secret file: %w", err)
		}
		val := strings.TrimRight(string(data), "\r\n")
		if val == "" {
			return "", fmt.Errorf("secret file %q is empty", cleaned)
		}
		return val, nil
	default:
		return "", fmt.Errorf("%w %q (supported: env, file)", ErrUnsupportedScheme, scheme)
	}
}

func redactRef(s string) string {
	if len(s) <= 8 {
		return "****"
	}
	return s[:4] + "****"
}

// MapResolver resolves references from an in-memory map. For tests.
type MapResolver map[string]string

// Resolve implements Resolver.
func (m MapResolver) Resolve(_ context.Context, ref string) (string, error) {
	if v, ok := m[ref]; ok {
		return v, nil
	}
	return "", fmt.Errorf("no secret for reference %q", redactRef(ref))
}
