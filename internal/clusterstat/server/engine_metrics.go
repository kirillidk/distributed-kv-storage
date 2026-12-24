package server

import (
	"io"
	"net/http"

	"github.com/kirillidk/distributed-kv-storage/internal/clusterstat/config"
)

// The target comes exclusively from the cluster manifest's component registry.
func (s *Server) handleEngineMetrics(w http.ResponseWriter, r *http.Request) {
	component, ok := s.collector.Lookup(r.PathValue("node_id"), config.TypeKVEngine, r.URL.Query().Get("shard_id"))
	if !ok || component.MetricsAddress == "" {
		http.NotFound(w, r)
		return
	}
	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, "http://"+component.MetricsAddress+"/metrics", nil)
	if err != nil {
		http.Error(w, "invalid metrics endpoint", http.StatusBadGateway)
		return
	}
	res, err := s.metricsHTTP.Do(req)
	if err != nil {
		http.Error(w, "engine metrics unavailable", http.StatusBadGateway)
		return
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		http.Error(w, "engine metrics unavailable", http.StatusBadGateway)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = io.Copy(w, io.LimitReader(res.Body, 256<<10))
}
