package auth

import (
	"context"
	"testing"
)

func TestActorDefaultsToAnonymous(t *testing.T) {
	if got := Actor(context.Background()); got != "anonymous" {
		t.Fatalf("actor = %q", got)
	}
	ctx := WithActor(context.Background(), "alice")
	if got := Actor(ctx); got != "alice" {
		t.Fatalf("actor = %q", got)
	}
	// An empty actor must not shadow the default.
	if got := Actor(WithActor(context.Background(), "")); got != "anonymous" {
		t.Fatalf("empty actor = %q", got)
	}
}

func TestProjectAccessUnrestrictedWithoutList(t *testing.T) {
	if !CanAccessProject(context.Background(), "any-project") {
		t.Fatal("local/single-tenant mode should allow access")
	}
	if !CanAccessProject(WithProjects(context.Background(), nil), "any-project") {
		t.Fatal("empty project list should allow access")
	}
}

func TestProjectAccessScopesAttachedProjects(t *testing.T) {
	ctx := WithProjects(context.Background(), []string{"p1", "p2"})
	if !CanAccessProject(ctx, "p1") || !CanAccessProject(ctx, "p2") {
		t.Fatal("listed project denied")
	}
	if CanAccessProject(ctx, "p3") {
		t.Fatal("unlisted project allowed")
	}
}

func TestRequestIDRoundTrip(t *testing.T) {
	if got := RequestID(context.Background()); got != "" {
		t.Fatalf("empty request id = %q", got)
	}
	if got := RequestID(WithRequestID(context.Background(), "req-123")); got != "req-123" {
		t.Fatalf("request id = %q", got)
	}
}
