package buildcache

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/unionai/content-cache/store/metadb"
)

const (
	refreshActionID = "fa00000000000000000000000000000000000000000000000000000000000000"
	refreshOutputID = "fb00000000000000000000000000000000000000000000000000000000000000"
)

// putNearExpiry uploads an artifact, then rewrites its entry with one minute
// left, as if most of the 24h TTL had passed.
func putNearExpiry(t *testing.T, handler *Handler, idx *Index, entries *metadb.EnvelopeIndex) {
	t.Helper()
	putArtifact(t, handler)
	entry, refresh, err := idx.Get(t.Context(), refreshActionID)
	require.NoError(t, err)
	require.False(t, refresh)
	require.NoError(t, entries.PutJSONWithOptions(t.Context(), refreshActionID, entry, nil, metadb.PutOptions{TTL: time.Minute}))
}

func putArtifact(t *testing.T, handler *Handler) {
	t.Helper()
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/"+refreshActionID+"?output_id="+refreshOutputID, strings.NewReader("artifact")))
	require.Equal(t, http.StatusNoContent, rec.Code)
}

func expiresAtMs(t *testing.T, entries *metadb.EnvelopeIndex) int64 {
	t.Helper()
	env, err := entries.GetEnvelope(t.Context(), refreshActionID)
	require.NoError(t, err)
	return env.ExpiresAtUnixMs
}

func getArtifact() *http.Request {
	return httptest.NewRequest(http.MethodGet, "/"+refreshActionID, nil)
}

func TestHandlerRefreshesEntriesInUse(t *testing.T) {
	tests := []struct {
		name     string
		request  func() *http.Request
		wantCode int
	}{
		{name: "hit", request: getArtifact, wantCode: http.StatusOK},
		{
			name: "already loaded put",
			request: func() *http.Request {
				return httptest.NewRequest(http.MethodPut, "/"+refreshActionID+"?output_id="+refreshOutputID, strings.NewReader("artifact"))
			},
			wantCode: http.StatusNoContent,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler, idx, entries, _ := newTestHandlerWithEntries(t)
			putNearExpiry(t, handler, idx, entries)

			before := time.Now()
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, tt.request())
			handler.refreshes.Wait()

			require.Equal(t, tt.wantCode, rec.Code)
			require.GreaterOrEqual(t, expiresAtMs(t, entries), before.Add(24*time.Hour).UnixMilli())
		})
	}
}

func TestHandlerLeavesFreshEntries(t *testing.T) {
	handler, _, entries, _ := newTestHandlerWithEntries(t)
	putArtifact(t, handler)
	want := expiresAtMs(t, entries)

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, getArtifact())
	handler.refreshes.Wait()

	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, want, expiresAtMs(t, entries))
}

func TestHandlerSkipsRefreshWhenBusy(t *testing.T) {
	tests := []struct {
		name string
		busy func(h *Handler)
	}{
		{
			name: "same entry in flight",
			busy: func(h *Handler) { h.refreshing[refreshActionID] = struct{}{} },
		},
		{
			name: "too many in flight",
			busy: func(h *Handler) {
				for i := range maxInflightRefreshes {
					h.refreshing[strconv.Itoa(i)] = struct{}{}
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler, idx, entries, _ := newTestHandlerWithEntries(t)
			putNearExpiry(t, handler, idx, entries)
			want := expiresAtMs(t, entries)
			tt.busy(handler)

			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, getArtifact())
			handler.refreshes.Wait()

			require.Equal(t, http.StatusOK, rec.Code)
			require.Equal(t, want, expiresAtMs(t, entries))
		})
	}
}
