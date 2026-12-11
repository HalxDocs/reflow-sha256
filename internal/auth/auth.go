// Package auth holds request identity + project authorization.
// v1: bearer-token API auth; project scoping per request; SSO/RBAC later.
package auth

import "context"

type ctxKey int

const (
	actorKey ctxKey = iota
	projectKey
	requestIDKey
)

// WithActor attaches an actor identity.
func WithActor(ctx context.Context, actor string) context.Context {
	return context.WithValue(ctx, actorKey, actor)
}

// Actor returns the actor for audit + logging. Defaults "anonymous".
func Actor(ctx context.Context) string {
	if v, ok := ctx.Value(actorKey).(string); ok && v != "" {
		return v
	}
	return "anonymous"
}

// WithProjects attaches permitted project IDs. Empty means unrestricted
// (single-tenant local mode); production always scopes.
func WithProjects(ctx context.Context, projectIDs []string) context.Context {
	return context.WithValue(ctx, projectKey, projectIDs)
}

// CanAccessProject checks project-level authorization. When no project list
// is attached (local single-tenant), access is allowed.
func CanAccessProject(ctx context.Context, projectID string) bool {
	v, ok := ctx.Value(projectKey).([]string)
	if !ok || len(v) == 0 {
		return true
	}
	for _, p := range v {
		if p == projectID {
			return true
		}
	}
	return false
}

// WithRequestID attaches a request correlation ID.
func WithRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, requestIDKey, id)
}

// RequestID returns the request correlation ID.
func RequestID(ctx context.Context) string {
	if v, ok := ctx.Value(requestIDKey).(string); ok {
		return v
	}
	return ""
}
