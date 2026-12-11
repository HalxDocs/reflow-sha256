// Package engine contains connector-independent batch planning and execution
// helpers: deterministic batch identity, keyset cursors, safe retry
// classification, and checkpoint advancement logic.
package engine

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/HalxDocs/reflow/internal/checkpoint"
	"github.com/HalxDocs/reflow/internal/connectors"
)

// DeriveBatchID returns a deterministic idempotency identity for a batch.
//
// Per the Reflow batch protocol, batch identity is derived from the immutable
// run + partition + key range. Retries of the same batch (same run, same
// partition, same key range) reuse the same ID; nothing else can collide.
func DeriveBatchID(runID, partitionID, startKey string, startValid bool, endKey string) string {
	// Canonical JSON encoding keeps field boundaries unambiguous.
	payload, _ := json.Marshal([]any{runID, partitionID, startKey, startValid, endKey})
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

// DeriveBatchIDFromConfig returns a batch ID anchored in the immutable run
// configuration hash plus partition and key range. configSnapshot must be
// canonical (e.g. json.Marshal of the immutable run config).
func DeriveBatchIDFromConfig(configSnapshot []byte, partitionID, startKey string, startValid bool, endKey string) string {
	sumCfg := sha256.Sum256(configSnapshot)
	return DeriveBatchID(hex.EncodeToString(sumCfg[:]), partitionID, startKey, startValid, endKey)
}

// CursorStart returns a cursor positioned before the first record.
func CursorStart() connectors.Cursor { return connectors.Cursor{Valid: false} }

// CursorAt returns a cursor positioned after key.
func CursorAt(key string) connectors.Cursor { return connectors.Cursor{Key: key, Valid: true} }

// NextBatchID computes the batch ID for a read starting at cursor.
func NextBatchID(runID, partitionID string, cursor connectors.Cursor, nextKey string) string {
	return DeriveBatchID(runID, partitionID, cursor.Key, cursor.Valid, nextKey)
}

// --- Retry classification ---------------------------------------------------

// RetryableError marks transient failures. Wrapping keeps the cause.
type RetryableError struct{ Err error }

func (e RetryableError) Error() string { return fmt.Sprintf("retryable: %v", e.Err) }
func (e RetryableError) Unwrap() error { return e.Err }

// PermanentError marks failures that retrying cannot fix.
type PermanentError struct{ Err error }

func (e PermanentError) Error() string { return fmt.Sprintf("permanent: %v", e.Err) }
func (e PermanentError) Unwrap() error { return e.Err }

// UncertainError marks outcomes that must be reconciled before retrying.
type UncertainError struct{ Err error }

func (e UncertainError) Error() string { return fmt.Sprintf("uncertain outcome: %v", e.Err) }
func (e UncertainError) Unwrap() error { return e.Err }

// Retryable wraps err as retryable.
func Retryable(err error) error { return RetryableError{Err: err} }

// Permanent wraps err as permanent.
func Permanent(err error) error { return PermanentError{Err: err} }

// Uncertain wraps err as outcome-uncertain.
func Uncertain(err error) error { return UncertainError{Err: err} }

// Classify maps a connector error to a retry class. Unknown errors are treated
// conservatively as uncertain rather than blindly retryable.
func Classify(err error) string {
	if err == nil {
		return "none"
	}
	var perm PermanentError
	if errors.As(err, &perm) || errors.Is(err, connectors.ErrPermanent) {
		return "permanent"
	}
	var retry RetryableError
	if errors.As(err, &retry) || errors.Is(err, connectors.ErrRetryable) {
		return "retryable"
	}
	var unc UncertainError
	if errors.As(err, &unc) || errors.Is(err, connectors.ErrUncertain) {
		return "uncertain"
	}
	// Conservative default: don't claim safe retry for an unknown outcome.
	return "uncertain"
}

// IsRetryable reports whether Temporal should retry err blindly. Uncertain
// outcomes are NOT retryable-blind; callers reconcile first. Because supported
// destination writes are idempotent, retry after reconciliation is safe.
func IsRetryable(err error) bool { return Classify(err) == "retryable" }

// IsUncertain reports whether err needs reconciliation.
func IsUncertain(err error) bool { return Classify(err) == "uncertain" }

// IsPermanent reports whether err cannot be fixed by retrying.
func IsPermanent(err error) bool { return Classify(err) == "permanent" }

// --- Checkpoint advancement ---------------------------------------------------

// BuildCheckpointAdvance constructs the checkpoint update for a committed
// batch. cur is the currently loaded checkpoint; nextKey is the last committed
// source key in the committed batch; batchID is the committed batch identity.
func BuildCheckpointAdvance(cur checkpoint.Checkpoint, nextKey string, batchID string) checkpoint.Checkpoint {
	keyCopy := nextKey
	batchCopy := batchID
	next := cur
	next.LastCommittedKey = &keyCopy
	next.BatchID = &batchCopy
	next.Status = checkpoint.StatusCommitted
	// next.Version stays at cur.Version; the store checks it and increments.
	return next
}
