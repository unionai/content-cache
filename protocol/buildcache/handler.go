package buildcache

import (
	"context"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	contentcache "github.com/unionai/content-cache"
	"github.com/unionai/content-cache/store"
	"github.com/unionai/content-cache/telemetry"
)

const (
	uploadRegistrationTTL = 10 * time.Minute

	// maxInflightRefreshes bounds the background TTL refreshes. When the
	// metadata database is slow, refreshes are skipped instead of piling up.
	maxInflightRefreshes = 64
)

// Handler implements the build cache HTTP API.
//
// GET /buildcache/{actionID}              → streams blob body with X-Output-ID + Content-Length headers
// PUT /buildcache/{actionID}?output_id=  → stores blob, returns 204
//
// A hit, or a PUT of an entry that is already stored, extends the entry's TTL
// once less than half of it is left, so entries that builds keep using do not
// expire and get rebuilt and uploaded again.
type Handler struct {
	index   *Index
	store   store.Store
	logger  *slog.Logger
	uploads *uploadRegistry

	refreshMu  sync.Mutex
	refreshing map[string]struct{}
	refreshes  sync.WaitGroup
}

// HandlerOption configures a Handler.
type HandlerOption func(*Handler)

// WithLogger sets the logger for the handler.
func WithLogger(logger *slog.Logger) HandlerOption {
	return func(h *Handler) { h.logger = logger }
}

// NewHandler creates a new build cache handler.
func NewHandler(index *Index, store store.Store, opts ...HandlerOption) *Handler {
	h := &Handler{
		index:      index,
		store:      store,
		logger:     slog.Default(),
		uploads:    newUploadRegistry(uploadRegistrationTTL, nil),
		refreshing: make(map[string]struct{}),
	}
	for _, opt := range opts {
		opt(h)
	}
	return h
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	actionID := strings.TrimPrefix(r.URL.Path, "/")
	if actionID == "" {
		http.Error(w, "missing action ID", http.StatusBadRequest)
		return
	}
	if !isValidHex(actionID) {
		http.Error(w, "invalid action ID: must be hex-encoded", http.StatusBadRequest)
		return
	}
	switch r.Method {
	case http.MethodGet:
		h.handleGet(w, r, actionID)
	case http.MethodPut:
		h.handlePut(w, r, actionID)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// isValidHex reports whether s is a non-empty, even-length hex string.
func isValidHex(s string) bool {
	if len(s) == 0 || len(s)%2 != 0 {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

func (h *Handler) handleGet(w http.ResponseWriter, r *http.Request, actionID string) {
	telemetry.SetEndpoint(r, "get")
	ctx := r.Context()
	logger := h.logger.With("action_id", actionID)

	entry, refresh, err := h.index.Get(ctx, actionID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			telemetry.SetCacheResult(r, telemetry.CacheMiss)
			http.NotFound(w, r)
			return
		}
		logger.Error("index get failed", "error", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	ref, err := contentcache.ParseBlobRef(entry.BlobHash)
	if err != nil {
		logger.Error("invalid blob ref in index", "blob_hash", entry.BlobHash, "error", err)
		http.NotFound(w, r)
		return
	}

	rc, err := h.store.Get(ctx, ref.Hash)
	if err != nil {
		logger.Warn("blob missing from store", "blob_hash", entry.BlobHash)
		telemetry.SetCacheResult(r, telemetry.CacheMiss)
		http.NotFound(w, r)
		return
	}
	defer func() { _ = rc.Close() }()
	if refresh {
		h.refreshInBackground(ctx, actionID)
	}

	telemetry.SetCacheResult(r, telemetry.CacheHit)
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("X-Output-ID", entry.OutputID)
	w.Header().Set("Content-Length", strconv.FormatInt(entry.Size, 10))
	if _, err := io.Copy(w, rc); err != nil {
		logger.Error("failed to stream blob", "error", err)
	}
}

func (h *Handler) handlePut(w http.ResponseWriter, r *http.Request, actionID string) {
	telemetry.SetEndpoint(r, "put")
	ctx := r.Context()
	logger := h.logger.With("action_id", actionID)

	outputID := r.URL.Query().Get("output_id")
	if outputID == "" {
		http.Error(w, "missing output_id query parameter", http.StatusBadRequest)
		return
	}

	lease, leader := h.uploads.acquire(actionID, outputID)
	if !leader {
		telemetry.RecordBuildCacheUpload(ctx, telemetry.BuildCacheUploadInflightFollower)
		w.WriteHeader(http.StatusNoContent)
		return
	}
	defer lease.release()

	entry, refresh, err := h.index.Get(ctx, actionID)
	switch {
	case err == nil && entry.OutputID == outputID:
		ref, parseErr := contentcache.ParseBlobRef(entry.BlobHash)
		if parseErr == nil {
			exists, hasErr := h.store.Has(ctx, ref.Hash)
			if hasErr != nil {
				logger.Error("failed to check existing blob", "blob_hash", entry.BlobHash, "error", hasErr)
				http.Error(w, "storage error", http.StatusInternalServerError)
				return
			}
			if exists {
				if refresh {
					h.refreshInBackground(ctx, actionID)
				}
				telemetry.RecordBuildCacheUpload(ctx, telemetry.BuildCacheUploadAlreadyLoaded)
				w.WriteHeader(http.StatusNoContent)
				return
			}
		}
	case err != nil && !errors.Is(err, ErrNotFound):
		logger.Error("index get failed", "error", err)
		http.Error(w, "index error", http.StatusInternalServerError)
		return
	}

	telemetry.RecordBuildCacheUpload(ctx, telemetry.BuildCacheUploadLeader)
	leaderSucceeded := false
	defer func() {
		event := telemetry.BuildCacheUploadLeaderFailure
		if leaderSucceeded {
			event = telemetry.BuildCacheUploadLeaderSuccess
		}
		telemetry.RecordBuildCacheUpload(context.Background(), event)
	}()
	stopCancellationCleanup := context.AfterFunc(ctx, lease.release)
	defer stopCancellationCleanup()

	hash, err := h.store.Put(ctx, r.Body)
	if err != nil {
		logger.Error("failed to store blob", "error", err)
		http.Error(w, "storage error", http.StatusInternalServerError)
		return
	}
	if err := ctx.Err(); err != nil {
		logger.Warn("upload cancelled before indexing", "error", err)
		http.Error(w, "upload cancelled", http.StatusInternalServerError)
		return
	}

	size, err := h.store.Size(ctx, hash)
	if err != nil {
		logger.Error("failed to get blob size after store", "error", err)
		http.Error(w, "storage error", http.StatusInternalServerError)
		return
	}
	if err := ctx.Err(); err != nil {
		logger.Warn("upload cancelled before indexing", "error", err)
		http.Error(w, "upload cancelled", http.StatusInternalServerError)
		return
	}

	uploadedEntry := &ActionEntry{
		OutputID: outputID,
		BlobHash: contentcache.NewBlobRef(hash).String(),
		Size:     size,
	}
	if err := h.index.Put(ctx, actionID, uploadedEntry); err != nil {
		logger.Error("failed to store index entry", "error", err)
		http.Error(w, "index error", http.StatusInternalServerError)
		return
	}

	logger.Debug("stored build artifact", "output_id", outputID, "size", size)
	leaderSucceeded = true
	w.WriteHeader(http.StatusNoContent)
}

// refreshInBackground extends the TTL of an entry that was just used without
// making the request wait for a metadata write. Each entry has at most one
// refresh in flight. When maxInflightRefreshes are running the refresh is
// skipped, and a later use of the entry tries again.
func (h *Handler) refreshInBackground(ctx context.Context, actionID string) {
	h.refreshMu.Lock()
	_, inflight := h.refreshing[actionID]
	full := len(h.refreshing) >= maxInflightRefreshes
	if !inflight && !full {
		h.refreshing[actionID] = struct{}{}
	}
	h.refreshMu.Unlock()
	if inflight {
		return
	}
	if full {
		telemetry.RecordBuildCacheRefresh(ctx, telemetry.BuildCacheRefreshSkipped)
		return
	}

	// The refresh outlives the request; keep its values but not its cancellation.
	ctx = context.WithoutCancel(ctx)
	h.refreshes.Go(func() {
		defer func() {
			h.refreshMu.Lock()
			delete(h.refreshing, actionID)
			h.refreshMu.Unlock()
		}()
		extended, err := h.index.Refresh(ctx, actionID)
		switch {
		case err != nil:
			h.logger.Warn("failed to refresh build cache entry", "action_id", actionID, "error", err)
			telemetry.RecordBuildCacheRefresh(ctx, telemetry.BuildCacheRefreshError)
		case extended:
			telemetry.RecordBuildCacheRefresh(ctx, telemetry.BuildCacheRefreshExtended)
		default:
			telemetry.RecordBuildCacheRefresh(ctx, telemetry.BuildCacheRefreshUnchanged)
		}
	})
}
