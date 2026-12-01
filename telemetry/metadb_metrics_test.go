package telemetry

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestRecordBuildCacheRefresh(t *testing.T) {
	reader := setupTestMetrics(t)
	meter := globalMetrics.meterProvider.Meter(meterName)
	refreshes, err := meter.Int64Counter("content_cache_buildcache_ttl_refreshes_total")
	require.NoError(t, err)
	globalMetrics.buildCacheRefreshesTotal = refreshes

	ctx := t.Context()
	RecordBuildCacheRefresh(ctx, BuildCacheRefreshExtended)
	RecordBuildCacheRefresh(ctx, BuildCacheRefreshExtended)
	RecordBuildCacheRefresh(ctx, BuildCacheRefreshSkipped)

	counts := map[string]int64{}
	for _, dp := range findCounter(collectMetrics(t, reader), "content_cache_buildcache_ttl_refreshes_total") {
		outcome, ok := dp.Attributes.Value("outcome")
		require.True(t, ok)
		counts[outcome.AsString()] = dp.Value
	}
	require.Equal(t, map[string]int64{"extended": 2, "skipped": 1}, counts)
}

func TestUpdateMetaDBStats(t *testing.T) {
	reader := setupTestMetrics(t)
	meter := globalMetrics.meterProvider.Meter(meterName)
	gauge := func(name string) metric.Int64Gauge {
		g, err := meter.Int64Gauge(name)
		require.NoError(t, err)
		return g
	}
	writeTime, err := meter.Float64Gauge("content_cache_metadb_write_time_seconds")
	require.NoError(t, err)
	globalMetrics.metaDBLastWriteTransaction = gauge("content_cache_metadb_last_write_transaction_id")
	globalMetrics.metaDBWriteCalls = gauge("content_cache_metadb_write_calls")
	globalMetrics.metaDBWriteTime = writeTime
	globalMetrics.metaDBSize = gauge("content_cache_metadb_size_bytes")
	globalMetrics.metaDBFreeBytes = gauge("content_cache_metadb_free_bytes")
	globalMetrics.metaDBFreePages = gauge("content_cache_metadb_free_pages")
	globalMetrics.metaDBPendingPages = gauge("content_cache_metadb_pending_pages")

	UpdateMetaDBStats(t.Context(), MetaDBStats{
		TxID:         7,
		Writes:       3,
		WriteTime:    time.Second,
		SizeBytes:    8192,
		FreeBytes:    4096,
		FreePages:    1,
		PendingPages: 2,
	})

	rm := collectMetrics(t, reader)
	for name, want := range map[string]int64{
		"content_cache_metadb_last_write_transaction_id": 7,
		"content_cache_metadb_write_calls":               3,
		"content_cache_metadb_size_bytes":                8192,
		"content_cache_metadb_free_bytes":                4096,
		"content_cache_metadb_free_pages":                1,
		"content_cache_metadb_pending_pages":             2,
	} {
		require.Equal(t, []int64{want}, int64GaugeValues(rm, name), name)
	}
}

func int64GaugeValues(rm metricdata.ResourceMetrics, name string) []int64 {
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			gauge, ok := m.Data.(metricdata.Gauge[int64])
			if !ok || m.Name != name {
				continue
			}
			values := make([]int64, 0, len(gauge.DataPoints))
			for _, dp := range gauge.DataPoints {
				values = append(values, dp.Value)
			}
			return values
		}
	}
	return nil
}
