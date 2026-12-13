package checkpoint

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
)

func ptr(s string) *string { return &s }

func TestCompareKeys(t *testing.T) {
	if c, err := CompareKeys("9", "10", KeyTypeInteger); err != nil || c != -1 {
		t.Fatalf("numeric compare: %d %v", c, err)
	}
	if c, err := CompareKeys("10", "9", KeyTypeInteger); err != nil || c != 1 {
		t.Fatalf("numeric compare: %d %v", c, err)
	}
	if c, err := CompareKeys(" 7 ", "7", KeyTypeInteger); err != nil || c != 0 {
		t.Fatalf("whitespace numeric compare: %d %v", c, err)
	}
	if c, _ := CompareKeys("a", "b", KeyTypeText); c != -1 {
		t.Fatalf("text compare: %d", c)
	}
	if _, err := CompareKeys("nope", "1", KeyTypeInteger); err == nil {
		t.Fatal("expected malformed integer error")
	}
	if _, err := CompareKeys("a", "b", KeyType("bogus")); err == nil {
		t.Fatal("expected unknown key type error")
	}
}

func TestCheckAdvanceVersionAndMonotonicity(t *testing.T) {
	cur := Checkpoint{Version: 2, LastCommittedKey: ptr("10")}

	if err := CheckAdvance(cur, Checkpoint{Version: 1, LastCommittedKey: ptr("20")}, KeyTypeInteger); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("version conflict: %v", err)
	}
	if err := CheckAdvance(cur, Checkpoint{Version: 2, LastCommittedKey: ptr("9")}, KeyTypeInteger); !errors.Is(err, ErrCheckpointBackwards) {
		t.Fatalf("backwards: %v", err)
	}
	if err := CheckAdvance(cur, Checkpoint{Version: 2, LastCommittedKey: ptr("10")}, KeyTypeInteger); err != nil {
		t.Fatalf("idempotent advance: %v", err)
	}
	if err := CheckAdvance(cur, Checkpoint{Version: 2, LastCommittedKey: ptr("11")}, KeyTypeInteger); err != nil {
		t.Fatalf("forward advance: %v", err)
	}
	if err := CheckAdvance(cur, Checkpoint{Version: 2}, KeyTypeInteger); !errors.Is(err, ErrCheckpointBackwards) {
		t.Fatalf("clearing key: %v", err)
	}
}

func TestMemoryLoadStartsPending(t *testing.T) {
	m := NewMemory()
	key := CheckpointKey{JobID: "j", RunID: "r", PartitionID: "p", KeyType: KeyTypeInteger}
	cp, err := m.Load(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	if cp.Version != 0 || cp.Status != StatusPending || cp.LastCommittedKey != nil {
		t.Fatalf("fresh checkpoint: %+v", cp)
	}
}

func TestMemoryAdvanceIsMonotonicAndVersioned(t *testing.T) {
	ctx := context.Background()
	m := NewMemory()
	key := CheckpointKey{JobID: "j", RunID: "r", PartitionID: "p", KeyType: KeyTypeInteger}

	if err := m.Advance(ctx, key, Checkpoint{Version: 0, LastCommittedKey: ptr("50")}); err != nil {
		t.Fatal(err)
	}
	cp, _ := m.Load(ctx, key)
	if cp.Version != 1 || cp.Status != StatusCommitted || *cp.LastCommittedKey != "50" {
		t.Fatalf("after advance: %+v", cp)
	}

	// Using the old version again must fail.
	if err := m.Advance(ctx, key, Checkpoint{Version: 0, LastCommittedKey: ptr("100")}); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("stale version: %v", err)
	}
	// Going backwards must fail.
	if err := m.Advance(ctx, key, Checkpoint{Version: 1, LastCommittedKey: ptr("40")}); !errors.Is(err, ErrCheckpointBackwards) {
		t.Fatalf("backwards: %v", err)
	}
	// Forward with the current version succeeds.
	if err := m.Advance(ctx, key, Checkpoint{Version: 1, LastCommittedKey: ptr("100")}); err != nil {
		t.Fatal(err)
	}
	cp, _ = m.Load(ctx, key)
	if cp.Version != 2 || *cp.LastCommittedKey != "100" {
		t.Fatalf("after second advance: %+v", cp)
	}
}

func TestMemoryConcurrentAdvanceHasOneWinner(t *testing.T) {
	ctx := context.Background()
	m := NewMemory()
	key := CheckpointKey{JobID: "j", RunID: "r", PartitionID: "p", KeyType: KeyTypeInteger}

	var wins atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if err := m.Advance(ctx, key, Checkpoint{Version: 0, LastCommittedKey: ptr("10")}); err == nil {
				wins.Add(1)
			}
		}(i)
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("winners = %d, want 1", wins.Load())
	}
}
