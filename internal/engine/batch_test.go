package engine

import (
	"errors"
	"testing"

	"github.com/HalxDocs/reflow/internal/checkpoint"
	"github.com/HalxDocs/reflow/internal/connectors"
)

func TestDeriveBatchIDDeterministic(t *testing.T) {
	a := DeriveBatchID("run-1", "partition-0", "", false, "100")
	b := DeriveBatchID("run-1", "partition-0", "", false, "100")
	if a != b {
		t.Fatalf("same inputs must derive same batch id: %q vs %q", a, b)
	}
	if a == "" || len(a) != 64 {
		t.Fatalf("batch id should be sha256 hex, got %q", a)
	}
}

func TestDeriveBatchIDSensitiveToAllInputs(t *testing.T) {
	base := DeriveBatchID("run-1", "partition-0", "1", true, "100")
	variants := []string{
		DeriveBatchID("run-2", "partition-0", "1", true, "100"),
		DeriveBatchID("run-1", "partition-1", "1", true, "100"),
		DeriveBatchID("run-1", "partition-0", "1", true, "101"),
		DeriveBatchID("run-1", "partition-0", "2", true, "100"),
		DeriveBatchID("run-1", "partition-0", "", false, "100"),
		DeriveBatchID("run-1", "partition-0", "1", true, "100"),
	}
	for i, v := range variants {
		if i == len(variants)-1 {
			continue // control
		}
		if v == base {
			t.Fatalf("variant %d collides with base", i)
		}
	}
}

func TestDeriveBatchIDFromConfig(t *testing.T) {
	cfg := []byte(`{"batch_size":1000,"source":{"table":"customers"}}`)
	a := DeriveBatchIDFromConfig(cfg, "partition-0", "", false, "50")
	b := DeriveBatchIDFromConfig(cfg, "partition-0", "", false, "50")
	c := DeriveBatchIDFromConfig([]byte(`{"batch_size":100}`), "partition-0", "", false, "50")
	if a != b || a == c {
		t.Fatalf("config-sensitive derivation failed: %q %q %q", a, b, c)
	}
}

func TestClassify(t *testing.T) {
	if got := Classify(nil); got != "none" {
		t.Fatalf("nil -> %q", got)
	}
	if !IsPermanent(Permanent(errors.New("x"))) {
		t.Fatal("Permanent misclassified")
	}
	if !IsRetryable(Retryable(errors.New("x"))) {
		t.Fatal("Retryable misclassified")
	}
	if !IsUncertain(Uncertain(errors.New("x"))) {
		t.Fatal("Uncertain misclassified")
	}
	if !IsUncertain(errors.New("mystery")) {
		t.Fatal("unknown error must default to uncertain, not blindly retryable")
	}
	if got := Classify(connectors.ErrRetryable); got != "retryable" {
		t.Fatalf("sentinel retryable -> %q", got)
	}
	if got := Classify(connectors.ErrPermanent); got != "permanent" {
		t.Fatalf("sentinel permanent -> %q", got)
	}
	if got := Classify(connectors.ErrUncertain); got != "uncertain" {
		t.Fatalf("sentinel uncertain -> %q", got)
	}
}

func TestCursorHelpers(t *testing.T) {
	if CursorStart().Valid {
		t.Fatal("start cursor must not be valid")
	}
	c := CursorAt("42")
	if !c.Valid || c.Key != "42" {
		t.Fatalf("CursorAt: %+v", c)
	}
}

func TestBuildCheckpointAdvance(t *testing.T) {
	cur := checkpoint.Checkpoint{RunID: "r", PartitionID: "p", Version: 3, Status: checkpoint.StatusRunning}
	next := BuildCheckpointAdvance(cur, "100", "batch-1")
	if next.LastCommittedKey == nil || *next.LastCommittedKey != "100" {
		t.Fatalf("last key not set: %+v", next)
	}
	if next.BatchID == nil || *next.BatchID != "batch-1" {
		t.Fatalf("batch id not set: %+v", next)
	}
	if next.Version != cur.Version {
		t.Fatalf("Version should remain cur.Version for CAS check; got %d", next.Version)
	}
	if next.Status != checkpoint.StatusCommitted {
		t.Fatalf("status %q", next.Status)
	}
}

func TestCompareKeysInteger(t *testing.T) {
	// numeric, not lexicographic: 9 < 10
	c, err := checkpoint.CompareKeys("9", "10", checkpoint.KeyTypeInteger)
	if err != nil || c != -1 {
		t.Fatalf("9 vs 10 integer: %d %v", c, err)
	}
	c, _ = checkpoint.CompareKeys("10", "9", checkpoint.KeyTypeInteger)
	if c != +1 {
		t.Fatalf("10 vs 9: %d", c)
	}
	if _, err := checkpoint.CompareKeys("abc", "1", checkpoint.KeyTypeInteger); err == nil {
		t.Fatal("invalid integer key must error")
	}
}

func TestCompareKeysText(t *testing.T) {
	c, _ := checkpoint.CompareKeys("10", "9", checkpoint.KeyTypeText)
	if c != -1 { // lexicographic: "10" < "9"
		t.Fatalf("text lexicographic 10 vs 9: %d", c)
	}
}

func TestCheckAdvanceMonotonic(t *testing.T) {
	one := "1"
	two := "2"
	three := "3"

	cur := checkpoint.Checkpoint{Version: 1, LastCommittedKey: &two, Status: checkpoint.StatusCommitted}

	// version conflict
	if err := checkpoint.CheckAdvance(cur, checkpoint.Checkpoint{Version: 0, LastCommittedKey: &three}, checkpoint.KeyTypeInteger); !errors.Is(err, checkpoint.ErrVersionConflict) {
		t.Fatalf("version conflict: %v", err)
	}
	// backwards
	if err := checkpoint.CheckAdvance(cur, checkpoint.Checkpoint{Version: 1, LastCommittedKey: &one}, checkpoint.KeyTypeInteger); !errors.Is(err, checkpoint.ErrCheckpointBackwards) {
		t.Fatalf("backwards: %v", err)
	}
	// clear
	if err := checkpoint.CheckAdvance(cur, checkpoint.Checkpoint{Version: 1}, checkpoint.KeyTypeInteger); !errors.Is(err, checkpoint.ErrCheckpointBackwards) {
		t.Fatalf("clear: %v", err)
	}
	// same key (replay) allowed
	if err := checkpoint.CheckAdvance(cur, checkpoint.Checkpoint{Version: 1, LastCommittedKey: &two}, checkpoint.KeyTypeInteger); err != nil {
		t.Fatalf("same key replay: %v", err)
	}
	// forward
	if err := checkpoint.CheckAdvance(cur, checkpoint.Checkpoint{Version: 1, LastCommittedKey: &three}, checkpoint.KeyTypeInteger); err != nil {
		t.Fatalf("forward: %v", err)
	}
	// numeric ordering: current 2, next 10 ok; next 9 rejected... 9>2 numeric! check current=10 next=9
	ten := "10"
	nine := "9"
	cur10 := checkpoint.Checkpoint{Version: 1, LastCommittedKey: &ten}
	if err := checkpoint.CheckAdvance(cur10, checkpoint.Checkpoint{Version: 1, LastCommittedKey: &nine}, checkpoint.KeyTypeInteger); !errors.Is(err, checkpoint.ErrCheckpointBackwards) {
		t.Fatalf("numeric backwards 10->9: %v", err)
	}
	// lexicographic would wrongly reject 9<10; numeric accepts 10->... we tested.
}

func TestMemoryCheckpointStore(t *testing.T) {
	store := checkpoint.NewMemory()
	key := checkpoint.CheckpointKey{JobID: "j", RunID: "r", PartitionID: "p", KeyType: checkpoint.KeyTypeInteger}

	cur, _ := store.Load(t.Context(), key)
	if cur.Version != 0 || cur.Status != checkpoint.StatusPending {
		t.Fatalf("fresh checkpoint: %+v", cur)
	}

	k1 := "1"
	if err := store.Advance(t.Context(), key, checkpoint.Checkpoint{LastCommittedKey: &k1, Version: cur.Version}); err != nil {
		t.Fatalf("advance1: %v", err)
	}
	cur, _ = store.Load(t.Context(), key)
	if cur.Version != 1 || cur.LastCommittedKey == nil || *cur.LastCommittedKey != "1" {
		t.Fatalf("after advance1: %+v", cur)
	}

	// stale version
	k2 := "2"
	if err := store.Advance(t.Context(), key, checkpoint.Checkpoint{LastCommittedKey: &k2, Version: 0}); !errors.Is(err, checkpoint.ErrVersionConflict) {
		t.Fatalf("stale version: %v", err)
	}
	// backwards
	k0 := "0"
	if err := store.Advance(t.Context(), key, checkpoint.Checkpoint{LastCommittedKey: &k0, Version: cur.Version}); !errors.Is(err, checkpoint.ErrCheckpointBackwards) {
		t.Fatalf("backwards: %v", err)
	}
	// forward
	if err := store.Advance(t.Context(), key, checkpoint.Checkpoint{LastCommittedKey: &k2, Version: cur.Version}); err != nil {
		t.Fatalf("forward: %v", err)
	}
}

func TestMemoryCheckpointConcurrent(t *testing.T) {
	store := checkpoint.NewMemory()
	key := checkpoint.CheckpointKey{JobID: "j", RunID: "r", PartitionID: "p", KeyType: checkpoint.KeyTypeInteger}

	// Two workers race to advance version 0 -> one wins.
	cur, _ := store.Load(t.Context(), key)
	k1, k2 := "1", "2"
	errCh := make(chan error, 2)
	go func() {
		errCh <- store.Advance(t.Context(), key, checkpoint.Checkpoint{LastCommittedKey: &k1, Version: cur.Version})
	}()
	go func() {
		errCh <- store.Advance(t.Context(), key, checkpoint.Checkpoint{LastCommittedKey: &k2, Version: cur.Version})
	}()
	e1, e2 := <-errCh, <-errCh
	successes := 0
	for _, e := range []error{e1, e2} {
		if e == nil {
			successes++
		} else if !errors.Is(e, checkpoint.ErrVersionConflict) && !errors.Is(e, checkpoint.ErrCheckpointBackwards) {
			t.Fatalf("unexpected error: %v", e)
		}
	}
	if successes != 1 {
		t.Fatalf("expected exactly one winner, got %d (errs %v %v)", successes, e1, e2)
	}
}

var _ connectors.CheckpointStore = checkpoint.NewMemory()
