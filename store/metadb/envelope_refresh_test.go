package metadb

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/bbolt"
)

func TestBoltDB_ExtendEnvelopeExpiry(t *testing.T) {
	now := time.Now()
	refreshBefore := now.Add(12 * time.Hour)
	extendTo := now.Add(24 * time.Hour)

	tests := []struct {
		name         string
		stored       bool
		expiresAt    time.Time // zero: the envelope never expires
		wantExtended bool
	}{
		{name: "missing"},
		{name: "never expires", stored: true},
		{name: "more than half left", stored: true, expiresAt: now.Add(23 * time.Hour)},
		{name: "less than half left", stored: true, expiresAt: now.Add(time.Minute), wantExtended: true},
		{name: "expired but not reaped", stored: true, expiresAt: now.Add(-time.Minute), wantExtended: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			db := setupEnvelopeTestDB(t)
			if tt.stored {
				env := &MetadataEnvelope{
					EnvelopeVersion: 1,
					ContentType:     ContentType_CONTENT_TYPE_JSON,
					Payload:         []byte(`{}`),
				}
				if !tt.expiresAt.IsZero() {
					env.ExpiresAtUnixMs = tt.expiresAt.UnixMilli()
				}
				require.NoError(t, db.PutEnvelope(ctx, "buildcache", "entry", "key", env))
			}

			extended, err := db.ExtendEnvelopeExpiry(ctx, "buildcache", "entry", "key", refreshBefore, extendTo)
			require.NoError(t, err)
			require.Equal(t, tt.wantExtended, extended)

			env, err := db.GetEnvelope(ctx, "buildcache", "entry", "key")
			if !tt.stored {
				require.ErrorIs(t, err, ErrNotFound)
				return
			}
			require.NoError(t, err)
			want := tt.expiresAt
			if tt.wantExtended {
				want = extendTo
			}
			var wantMs int64
			if !want.IsZero() {
				wantMs = want.UnixMilli()
			}
			require.Equal(t, wantMs, env.ExpiresAtUnixMs)
		})
	}
}

func TestBoltDB_ExtendEnvelopeExpiryMovesExpiryIndex(t *testing.T) {
	ctx := t.Context()
	db := setupEnvelopeTestDB(t)
	now := time.Now()
	require.NoError(t, db.PutEnvelope(ctx, "buildcache", "entry", "key", &MetadataEnvelope{
		EnvelopeVersion: 1,
		ContentType:     ContentType_CONTENT_TYPE_JSON,
		Payload:         []byte(`{}`),
		ExpiresAtUnixMs: now.Add(-time.Minute).UnixMilli(),
	}))
	snapshot, err := db.GetExpiredEnvelopes(ctx, now, 10)
	require.NoError(t, err)
	require.Len(t, snapshot, 1)

	extendTo := now.Add(2 * time.Hour)
	extended, err := db.ExtendEnvelopeExpiry(ctx, "buildcache", "entry", "key", now.Add(time.Hour), extendTo)
	require.NoError(t, err)
	require.True(t, extended)

	// A reaper holding the old snapshot must leave the extended entry alone.
	deleted, err := db.DeleteExpiredEnvelopes(ctx, snapshot)
	require.NoError(t, err)
	require.Zero(t, deleted)

	expired, err := db.GetExpiredEnvelopes(ctx, now.Add(time.Hour), 10)
	require.NoError(t, err)
	require.Empty(t, expired)
	expired, err = db.GetExpiredEnvelopes(ctx, now.Add(3*time.Hour), 10)
	require.NoError(t, err)
	require.Len(t, expired, 1)
	require.Equal(t, extendTo.UnixMilli(), expired[0].ExpiresAt.UnixMilli())
}

func TestEnvelopeIndex_Refresh(t *testing.T) {
	ctx := t.Context()
	idx, _ := setupEnvelopeIndex(t, "buildcache", "entry", 24*time.Hour)
	require.NoError(t, idx.PutWithOptions(ctx, "used", []byte(`{}`), ContentType_CONTENT_TYPE_JSON, nil, PutOptions{TTL: time.Minute}))
	env, err := idx.GetEnvelope(ctx, "used")
	require.NoError(t, err)
	require.True(t, idx.NeedsRefresh(env))

	before := time.Now()
	extended, err := idx.Refresh(ctx, "used")
	require.NoError(t, err)
	require.True(t, extended)

	env, err = idx.GetEnvelope(ctx, "used")
	require.NoError(t, err)
	require.False(t, idx.NeedsRefresh(env))
	require.GreaterOrEqual(t, env.ExpiresAtUnixMs, before.Add(24*time.Hour).UnixMilli())

	// Within half the TTL a second refresh writes nothing.
	extended, err = idx.Refresh(ctx, "used")
	require.NoError(t, err)
	require.False(t, extended)

	extended, err = idx.Refresh(ctx, "missing")
	require.NoError(t, err)
	require.False(t, extended)
}

func TestEnvelopeIndex_RefreshWithoutTTL(t *testing.T) {
	ctx := t.Context()
	idx, _ := setupEnvelopeIndex(t, "npm", "metadata", 0)
	require.NoError(t, idx.PutWithOptions(ctx, "pkg", []byte(`{}`), ContentType_CONTENT_TYPE_JSON, nil, PutOptions{TTL: time.Minute}))
	env, err := idx.GetEnvelope(ctx, "pkg")
	require.NoError(t, err)
	require.False(t, idx.NeedsRefresh(env))

	extended, err := idx.Refresh(ctx, "pkg")
	require.NoError(t, err)
	require.False(t, extended)
}

func TestBoltDB_OpenRebuildsFreelist(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metadata.db")
	bucket := []byte("scratch")

	// A file written with bbolt's defaults, as older versions did: the
	// freelist is stored in the file, and deletes left free pages behind.
	old, err := bbolt.Open(path, 0o600, nil)
	require.NoError(t, err)
	value := make([]byte, 1024)
	require.NoError(t, old.Update(func(tx *bbolt.Tx) error {
		b, err := tx.CreateBucket(bucket)
		if err != nil {
			return err
		}
		for i := range 1000 {
			if err := b.Put(fmt.Appendf(nil, "key-%04d", i), value); err != nil {
				return err
			}
		}
		return nil
	}))
	require.NoError(t, old.Update(func(tx *bbolt.Tx) error {
		b := tx.Bucket(bucket)
		for i := 1; i < 1000; i++ {
			if err := b.Delete(fmt.Appendf(nil, "key-%04d", i)); err != nil {
				return err
			}
		}
		return nil
	}))
	require.NoError(t, old.Close())

	// The first open reads the stored freelist and stops storing it; the
	// second has to rebuild it by scanning the file.
	for range 2 {
		db := NewBoltDB()
		require.NoError(t, db.Open(path))
		require.True(t, db.DB().NoFreelistSync)
		require.Equal(t, bbolt.FreelistMapType, db.DB().FreelistType)
		require.Equal(t, mmapFlags, db.DB().MmapFlags)
		require.Positive(t, db.DB().Stats().FreePageN)
		require.NoError(t, db.DB().View(func(tx *bbolt.Tx) error {
			require.NotNil(t, tx.Bucket(bucket).Get([]byte("key-0000")))
			return nil
		}))
		require.NoError(t, db.Close())
	}
}
