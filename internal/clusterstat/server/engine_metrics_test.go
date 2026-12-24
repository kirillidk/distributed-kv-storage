package server

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/kirillidk/distributed-kv-storage/internal/clusterstat/collector"
	"github.com/kirillidk/distributed-kv-storage/internal/clusterstat/config"
	"github.com/stretchr/testify/require"
)

func TestEngineMetricsUseConfiguredReplica(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/metrics" || r.URL.RawQuery != "" {
			http.Error(w, "unexpected request", http.StatusBadRequest)
			return
		}
		_, _ = fmt.Fprintln(w, "kvengine_value_logical_bytes 20")
	}))
	t.Cleanup(upstream.Close)

	components := []config.Component{
		{NodeID: "n1", ShardID: "orders", Type: config.TypeKVEngine, MetricsAddress: strings.TrimPrefix(upstream.URL, "http://")},
	}
	s := New("127.0.0.1:0", collector.New(components, time.Hour, time.Second), components, time.Second, "")
	t.Cleanup(func() { require.NoError(t, s.Shutdown(t.Context())) })
	const endpoint = "/api/v1/components/n1/kv-engine/metrics"
	for query, want := range map[string]int{
		"?shard_id=orders&address=foreign.invalid": http.StatusOK,
		"?shard_id=missing":                        http.StatusNotFound,
	} {
		rec := httptest.NewRecorder()
		s.httpServer.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, endpoint+query, nil))
		require.Equal(t, want, rec.Code)
		if want == http.StatusOK {
			require.Equal(t, "kvengine_value_logical_bytes 20\n", rec.Body.String())
		}
	}
}
