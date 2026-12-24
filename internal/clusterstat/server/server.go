package server

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strconv"
	"time"

	"github.com/kirillidk/distributed-kv-storage/internal/clusterstat/collector"
	"github.com/kirillidk/distributed-kv-storage/internal/clusterstat/config"
	"github.com/kirillidk/distributed-kv-storage/internal/clusterstat/logclient"
	"github.com/kirillidk/distributed-kv-storage/internal/clusterstat/promclient"
	"github.com/kirillidk/distributed-kv-storage/internal/clusterstat/web"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
)

type Server struct {
	httpServer  *http.Server
	collector   *collector.Collector
	logs        *logclient.Client
	prom        *promclient.Client
	metricsHTTP *http.Client
}

func New(addr string, col *collector.Collector, components []config.Component, checkTimeout time.Duration, prometheusURL string) *Server {
	mux := http.NewServeMux()

	s := &Server{
		collector: col,
		logs:      logclient.New(components, checkTimeout),
		prom:      promclient.New(prometheusURL, 5*time.Second),
		metricsHTTP: &http.Client{Timeout: checkTimeout, Transport: &http.Transport{},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		httpServer: &http.Server{
			Addr:              addr,
			Handler:           mux,
			ReadHeaderTimeout: 5 * time.Second,
		},
	}

	mux.HandleFunc("GET /api/v1/components", s.handleComponents)
	mux.HandleFunc("GET /api/v1/components/{node_id}/{type}/logs", s.handleComponentLogsAPI)
	mux.HandleFunc("GET /api/v1/components/{node_id}/kv-engine/metrics", s.handleEngineMetrics)
	mux.HandleFunc("GET /api/v1/metrics/query_range", s.handleMetricsQueryRange)
	mux.HandleFunc("GET /api/v1/metrics/status", s.handleMetricsStatus)
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /{$}", s.serveIndex)
	mux.HandleFunc("GET /components/{node_id}/{type}/logs", s.serveLogsPage)
	mux.HandleFunc("GET /metrics", s.serveMetricsPage)

	return s
}

func (s *Server) AddComponents(components []config.Component) {
	s.logs.AddComponents(components)
	s.collector.AddComponents(components)
}

func (s *Server) Start() error {
	log.Printf("HTTP listening on %s", s.httpServer.Addr)
	err := s.httpServer.ListenAndServe()
	if err != nil && err != http.ErrServerClosed {
		return err
	}

	return nil
}

func (s *Server) Shutdown(ctx context.Context) error {
	s.metricsHTTP.CloseIdleConnections()
	return errors.Join(s.httpServer.Shutdown(ctx), s.logs.Close())
}

// ServeManifestStatus registers the cluster's read-only rollout endpoint.
func (s *Server) ServeManifestStatus(clusterID, coordinatorID string) {
	s.httpServer.Handler.(*http.ServeMux).HandleFunc("GET /api/v1/manifest", func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query()
		nodeID := query.Get("node_id")
		if nodeID == "" {
			nodeID = coordinatorID
		}
		if _, found := s.collector.Lookup(nodeID, config.TypeRepl, ""); !found {
			http.NotFound(w, r)
			return
		}
		state, err := s.logs.ManifestStatus(r.Context(), clusterID, nodeID, query.Get("shard_id"))
		if status.Code(err) == codes.NotFound {
			http.NotFound(w, r)
			return
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		data, err := (protojson.MarshalOptions{UseProtoNames: true}).Marshal(state)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(data)
	})
}

func (s *Server) serveIndex(w http.ResponseWriter, r *http.Request) {
	data, err := web.FS.ReadFile("index.html")
	if err != nil {
		http.Error(w, "index.html not found", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(data)
}

func (s *Server) serveLogsPage(w http.ResponseWriter, r *http.Request) {
	nodeID := r.PathValue("node_id")
	typ := config.ComponentType(r.PathValue("type"))
	if _, ok := s.collector.Lookup(nodeID, typ, r.URL.Query().Get("shard_id")); !ok {
		http.NotFound(w, r)
		return
	}

	data, err := web.FS.ReadFile("logs.html")

	if err != nil {
		http.Error(w, "logs.html not found", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(data)
}

func (s *Server) handleComponents(w http.ResponseWriter, r *http.Request) {
	states := s.collector.Snapshot()

	type item struct {
		NodeID    string     `json:"node_id"`
		ShardID   string     `json:"shard_id,omitempty"`
		Type      string     `json:"type"`
		Address   string     `json:"address"`
		Status    string     `json:"status"`
		CheckedAt *time.Time `json:"checked_at"`
		Error     string     `json:"error"`
	}
	resp := struct {
		Components []item `json:"components"`
	}{Components: make([]item, 0, len(states))}

	for _, st := range states {
		var checked *time.Time
		if !st.CheckedAt.IsZero() {
			t := st.CheckedAt
			checked = &t
		}
		resp.Components = append(resp.Components, item{
			NodeID:    st.NodeID,
			ShardID:   st.ShardID,
			Type:      string(st.Type),
			Address:   st.Address,
			Status:    string(st.Status),
			CheckedAt: checked,
			Error:     st.Error,
		})
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		log.Printf("encode /api/v1/components: %v", err)
	}
}

func (s *Server) handleComponentLogsAPI(w http.ResponseWriter, r *http.Request) {
	nodeID := r.PathValue("node_id")
	typ := config.ComponentType(r.PathValue("type"))

	st, ok := s.collector.Lookup(nodeID, typ, r.URL.Query().Get("shard_id"))
	if !ok {
		http.NotFound(w, r)
		return
	}

	var offset uint64
	if values, ok := r.URL.Query()["offset"]; ok {
		if len(values) != 1 {
			http.Error(w, "offset must be a single unsigned integer", http.StatusBadRequest)
			return
		}
		var err error
		offset, err = strconv.ParseUint(values[0], 10, 64)
		if err != nil {
			http.Error(w, "offset must be an unsigned 64-bit integer", http.StatusBadRequest)
			return
		}
	}
	result, err := s.logs.ReadPage(r.Context(), nodeID, typ, st.ShardID, offset, logclient.PageBytes)

	type respBody struct {
		NodeID     string `json:"node_id"`
		ShardID    string `json:"shard_id,omitempty"`
		Type       string `json:"type"`
		Address    string `json:"address"`
		Status     string `json:"status"`
		Error      string `json:"error"`
		Source     string `json:"source"`
		ReplAddr   string `json:"repl_addr,omitempty"`
		NextOffset uint64 `json:"next_offset"`
		EOF        bool   `json:"eof"`
		// JSON encodes bytes as base64, preserving partial UTF-8 between pages.
		Data       []byte   `json:"data"`
		Lines      []string `json:"lines"`
		FetchError string   `json:"fetch_error,omitempty"`
	}

	out := respBody{
		NodeID:     st.NodeID,
		ShardID:    st.ShardID,
		Type:       string(st.Type),
		Address:    st.Address,
		Status:     string(st.Status),
		Error:      st.Error,
		Source:     "repl.v1.ReplAdminService.ReadLogs",
		NextOffset: offset,
		Data:       []byte{},
		Lines:      []string{},
	}

	if err != nil {
		out.FetchError = err.Error()
	} else {
		out.ReplAddr = result.ReplAddr
		out.NextOffset = result.NextOffset
		out.EOF = result.EOF
		out.Data = result.Data
		out.Lines = result.Lines
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if err := json.NewEncoder(w).Encode(out); err != nil {
		log.Printf("encode component logs: %v", err)
	}
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

func (s *Server) serveMetricsPage(w http.ResponseWriter, r *http.Request) {
	data, err := web.FS.ReadFile("metrics.html")
	if err != nil {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write([]byte(`<!doctype html><title>Metrics</title><p>metrics.html coming soon</p><p><a href="/">back</a></p>`))
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(data)
}

func (s *Server) handleMetricsStatus(w http.ResponseWriter, r *http.Request) {
	out := map[string]any{
		"configured": s.prom.Configured(),
		"ok":         false,
	}

	if !s.prom.Configured() {
		out["error"] = "prometheus URL is not configured"
	} else if err := s.prom.Ready(r.Context()); err != nil {
		out["error"] = err.Error()
	} else {
		out["ok"] = true
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(out)
}

func (s *Server) handleMetricsQueryRange(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	query := q.Get("query")
	if query == "" {
		http.Error(w, "query is required", http.StatusBadRequest)
		return
	}

	end := time.Now()
	start := end.Add(-15 * time.Minute)
	step := 15 * time.Second

	if v := q.Get("start"); v != "" {
		sec, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			http.Error(w, "start must be unix seconds", http.StatusBadRequest)
			return
		}
		start = time.Unix(sec, 0)
	}
	if v := q.Get("end"); v != "" {
		sec, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			http.Error(w, "end must be unix seconds", http.StatusBadRequest)
			return
		}
		end = time.Unix(sec, 0)
	}
	if v := q.Get("step"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			http.Error(w, "step must be duration (e.g. 15s)", http.StatusBadRequest)
			return
		}
		step = d
	}

	result, err := s.prom.QueryRange(r.Context(), query, start, end, step)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadGateway)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(result)
}
