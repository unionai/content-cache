package buildcache

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/unionai/content-cache/store/metadb"
)

// Index manages the actionID → blob mapping using metadb envelope storage.
type Index struct {
	entries *metadb.EnvelopeIndex // protocol="buildcache", kind="entry"
}

// NewIndex creates a new build cache index backed by the given envelope index.
func NewIndex(entries *metadb.EnvelopeIndex) *Index {
	return &Index{entries: entries}
}

// Get retrieves the entry for the given actionID. The bool reports that less
// than half of the entry's TTL is left: a caller that uses the entry should
// Refresh it so it stays cached while builds keep using it.
func (idx *Index) Get(ctx context.Context, actionID string) (*ActionEntry, bool, error) {
	data, env, err := idx.entries.GetWithEnvelope(ctx, actionID)
	if err != nil {
		if errors.Is(err, metadb.ErrNotFound) {
			return nil, false, ErrNotFound
		}
		return nil, false, err
	}
	var entry ActionEntry
	if err := json.Unmarshal(data, &entry); err != nil {
		return nil, false, err
	}
	return &entry, idx.entries.NeedsRefresh(env), nil
}

// Put stores an entry for the given actionID.
//
// Build cache entries deliberately do not pin their blobs. S3-FIFO and full GC
// may reclaim build artifacts; a mapping whose blob has been removed is treated
// as a cache miss and later removed by normal TTL expiry.
func (idx *Index) Put(ctx context.Context, actionID string, entry *ActionEntry) error {
	return idx.entries.PutJSON(ctx, actionID, entry, nil)
}

// Refresh extends the entry's TTL to a full TTL from now if less than half of
// it is left. It reports whether the TTL changed.
func (idx *Index) Refresh(ctx context.Context, actionID string) (bool, error) {
	return idx.entries.Refresh(ctx, actionID)
}
