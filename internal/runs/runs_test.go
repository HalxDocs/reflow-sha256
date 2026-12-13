package runs

import "testing"

func TestStatusValid(t *testing.T) {
	valid := []Status{
		StatusCreated, StatusValidated, StatusRunning, StatusPaused,
		StatusCompleted, StatusFailed, StatusCancelled, StatusNeedsReconciliation,
	}
	for _, s := range valid {
		if !s.Valid() {
			t.Fatalf("%q should be valid", s)
		}
	}
	if Status("bogus").Valid() {
		t.Fatal("bogus status reported valid")
	}
}

func TestValidTransitions(t *testing.T) {
	allowed := [][2]Status{
		{StatusCreated, StatusValidated},
		{StatusCreated, StatusRunning},
		{StatusCreated, StatusCancelled},
		{StatusValidated, StatusRunning},
		{StatusRunning, StatusPaused},
		{StatusPaused, StatusRunning},
		{StatusRunning, StatusCompleted},
		{StatusRunning, StatusNeedsReconciliation},
		{StatusNeedsReconciliation, StatusRunning},
		{StatusNeedsReconciliation, StatusCompleted},
	}
	for _, pair := range allowed {
		if !ValidTransition(pair[0], pair[1]) {
			t.Fatalf("%s -> %s should be allowed", pair[0], pair[1])
		}
	}
	denied := [][2]Status{
		{StatusCompleted, StatusRunning},
		{StatusFailed, StatusRunning},
		{StatusCancelled, StatusRunning},
		{StatusPaused, StatusCompleted},
		{StatusCreated, StatusNeedsReconciliation},
	}
	for _, pair := range denied {
		if ValidTransition(pair[0], pair[1]) {
			t.Fatalf("%s -> %s should be denied", pair[0], pair[1])
		}
	}
	// Self transitions are idempotent no-ops.
	for _, s := range []Status{StatusRunning, StatusPaused, StatusCompleted} {
		if !ValidTransition(s, s) {
			t.Fatalf("%s -> %s should be allowed", s, s)
		}
	}
}
