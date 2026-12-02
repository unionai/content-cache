package s3fifo

import (
	"math"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/bbolt"
)

func openTestDB(t *testing.T) *bbolt.DB {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "s3fifo-*.db")
	require.NoError(t, err)
	f.Close()

	db, err := bbolt.Open(f.Name(), 0o600, &bbolt.Options{NoSync: true})
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	return db
}

func newTestQueues(t *testing.T) *BoltQueues {
	t.Helper()
	q, err := NewBoltQueues(openTestDB(t))
	require.NoError(t, err)
	return q
}

func pushHead(t *testing.T, q Queues, queue, hash string) bool {
	t.Helper()
	replaced, err := q.PushHead(queue, hash)
	require.NoError(t, err)
	return replaced
}

// ghostAdd adds hash to the ghost set without trimming it.
func ghostAdd(t *testing.T, q Queues, hash string) {
	t.Helper()
	_, err := q.GhostAdd(hash, math.MaxInt)
	require.NoError(t, err)
}

func TestPushHeadPopTailFIFO(t *testing.T) {
	q := newTestQueues(t)

	require.False(t, pushHead(t, q, QueueSmall, "a"))
	require.False(t, pushHead(t, q, QueueSmall, "b"))
	require.False(t, pushHead(t, q, QueueSmall, "c"))

	// Tail is oldest (first inserted).
	got, err := q.PopTail(QueueSmall)
	require.NoError(t, err)
	require.Equal(t, "a", got)

	got, err = q.PopTail(QueueSmall)
	require.NoError(t, err)
	require.Equal(t, "b", got)

	got, err = q.PopTail(QueueSmall)
	require.NoError(t, err)
	require.Equal(t, "c", got)

	// Queue is now empty.
	_, err = q.PopTail(QueueSmall)
	require.ErrorIs(t, err, ErrQueueEmpty)
}

func TestPushHeadExistingHashIsIdempotent(t *testing.T) {
	q := newTestQueues(t)

	require.False(t, pushHead(t, q, QueueSmall, "a"))
	require.False(t, pushHead(t, q, QueueSmall, "b"))
	require.True(t, pushHead(t, q, QueueSmall, "a"))

	n, err := q.Len(QueueSmall)
	require.NoError(t, err)
	require.Equal(t, 2, n, "queue should contain one entry per hash")

	got, err := q.PopTail(QueueSmall)
	require.NoError(t, err)
	require.Equal(t, "b", got, "existing hash should move to the head without leaving stale FIFO entries")

	got, err = q.PopTail(QueueSmall)
	require.NoError(t, err)
	require.Equal(t, "a", got)

	_, err = q.PopTail(QueueSmall)
	require.ErrorIs(t, err, ErrQueueEmpty)
}

// Eviction and Remove call these one at a time under the Manager's exclusive
// lock, so nothing can join their batch: a batch window would only delay
// every step.
func TestSerializedWritesDoNotWaitForBatchWindow(t *testing.T) {
	db := openTestDB(t)
	q, err := NewBoltQueues(db)
	require.NoError(t, err)
	db.MaxBatchDelay = time.Second
	db.MaxBatchSize = 1000

	steps := []struct {
		name string
		run  func() error
	}{
		{"PushHead", func() error { _, err := q.PushHead(QueueSmall, "a"); return err }},
		{"PopTail", func() error { _, err := q.PopTail(QueueSmall); return err }},
		{"GhostAdd", func() error { _, err := q.GhostAdd("a", 10); return err }},
		{"GhostRemove", func() error { return q.GhostRemove("a") }},
		{"Remove", func() error { _, err := q.Remove(QueueMain, "a"); return err }},
	}
	for _, step := range steps {
		start := time.Now()
		require.NoError(t, step.run(), step.name)
		require.Less(t, time.Since(start), 500*time.Millisecond, "%s waited for the batch window", step.name)
	}
}

func TestPushHeadBatchedUsesBatchWindow(t *testing.T) {
	db := openTestDB(t)
	q, err := NewBoltQueues(db)
	require.NoError(t, err)
	db.MaxBatchDelay = 200 * time.Millisecond
	db.MaxBatchSize = 1000

	start := time.Now()
	_, err = q.PushHeadBatched(QueueSmall, "a")
	require.NoError(t, err)
	require.GreaterOrEqual(t, time.Since(start), 200*time.Millisecond)

	got, err := q.PopTail(QueueSmall)
	require.NoError(t, err)
	require.Equal(t, "a", got)
}

func TestPopTailEmptyQueue(t *testing.T) {
	q := newTestQueues(t)
	_, err := q.PopTail(QueueMain)
	require.ErrorIs(t, err, ErrQueueEmpty)
}

func TestRemove(t *testing.T) {
	q := newTestQueues(t)

	pushHead(t, q, QueueSmall, "x")
	pushHead(t, q, QueueSmall, "y")
	pushHead(t, q, QueueSmall, "z")

	removed, err := q.Remove(QueueSmall, "y")
	require.NoError(t, err)
	require.True(t, removed)

	// "y" is gone; "x" and "z" remain in FIFO order.
	got, err := q.PopTail(QueueSmall)
	require.NoError(t, err)
	require.Equal(t, "x", got)

	got, err = q.PopTail(QueueSmall)
	require.NoError(t, err)
	require.Equal(t, "z", got)
}

func TestRemoveNotPresent(t *testing.T) {
	q := newTestQueues(t)
	removed, err := q.Remove(QueueSmall, "missing")
	require.NoError(t, err)
	require.False(t, removed)
}

func TestLen(t *testing.T) {
	q := newTestQueues(t)

	n, err := q.Len(QueueSmall)
	require.NoError(t, err)
	require.Equal(t, 0, n)

	pushHead(t, q, QueueSmall, "a")
	pushHead(t, q, QueueSmall, "b")

	n, err = q.Len(QueueSmall)
	require.NoError(t, err)
	require.Equal(t, 2, n)
}

func TestGhostContainsAddRemove(t *testing.T) {
	q := newTestQueues(t)

	found, err := q.GhostContains("h1")
	require.NoError(t, err)
	require.False(t, found)

	ghostAdd(t, q, "h1")
	ghostAdd(t, q, "h2")

	found, err = q.GhostContains("h1")
	require.NoError(t, err)
	require.True(t, found)

	require.NoError(t, q.GhostRemove("h1"))

	found, err = q.GhostContains("h1")
	require.NoError(t, err)
	require.False(t, found)
}

func TestGhostAddExistingHashIsIdempotent(t *testing.T) {
	q := newTestQueues(t)

	ghostAdd(t, q, "h1")
	ghostAdd(t, q, "h2")
	n, err := q.GhostAdd("h1", 2)
	require.NoError(t, err)
	require.Equal(t, 2, n, "ghost queue should contain one entry per hash")

	n, err = q.GhostLen()
	require.NoError(t, err)
	require.Equal(t, 2, n)

	// Adding "h3" with room for two trims the oldest entry, "h2".
	n, err = q.GhostAdd("h3", 2)
	require.NoError(t, err)
	require.Equal(t, 2, n)

	found, err := q.GhostContains("h1")
	require.NoError(t, err)
	require.True(t, found, "re-added hash should be treated as newest")

	found, err = q.GhostContains("h2")
	require.NoError(t, err)
	require.False(t, found, "oldest ghost entry should be trimmed")
}

func TestGhostAddTrimsToMaxEntries(t *testing.T) {
	q := newTestQueues(t)

	for _, h := range []string{"a", "b", "c", "d"} {
		ghostAdd(t, q, h)
	}

	// The limit can shrink between calls (it follows the main queue's
	// length), so one add may trim several entries.
	n, err := q.GhostAdd("e", 3)
	require.NoError(t, err)
	require.Equal(t, 3, n)

	n, err = q.GhostLen()
	require.NoError(t, err)
	require.Equal(t, 3, n)

	// Oldest entries ("a" and "b") should have been removed.
	for _, evicted := range []string{"a", "b"} {
		found, err := q.GhostContains(evicted)
		require.NoError(t, err)
		require.False(t, found, "expected %q evicted from ghost", evicted)
	}
	for _, kept := range []string{"c", "d", "e"} {
		found, err := q.GhostContains(kept)
		require.NoError(t, err)
		require.True(t, found, "expected %q kept in ghost", kept)
	}
}

func TestAdmitGhostHit(t *testing.T) {
	q := newTestQueues(t)

	// Simulate an eviction: hash ends up in ghost.
	ghostAdd(t, q, "gh1")

	// On re-admission (ghost hit): remove from ghost, add to main.
	admitted, err := q.AdmitGhostHit("gh1")
	require.NoError(t, err)
	require.True(t, admitted)

	found, err := q.GhostContains("gh1")
	require.NoError(t, err)
	require.False(t, found, "ghost hit should remove from ghost")

	n, err := q.Len(QueueMain)
	require.NoError(t, err)
	require.Equal(t, 1, n)

	admitted, err = q.AdmitGhostHit("gh1")
	require.NoError(t, err)
	require.False(t, admitted, "a consumed ghost entry must not be admitted twice")
}

func TestForEach(t *testing.T) {
	q := newTestQueues(t)

	for _, h := range []string{"x", "y", "z"} {
		pushHead(t, q, QueueSmall, h)
	}

	var got []string
	err := q.ForEach(QueueSmall, func(hash string) error {
		got = append(got, hash)
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, []string{"x", "y", "z"}, got)
}
