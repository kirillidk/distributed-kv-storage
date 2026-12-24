//go:build unix

package main

import (
	"context"
	"io"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"

	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

type engineMetrics struct {
	Logical     *float64 `json:"logical"`
	Stored      *float64 `json:"stored"`
	MemoryLimit *float64 `json:"memory_limit"`
	RSS         *float64 `json:"rss"`
	Version     string   `json:"version"`
	Compression string   `json:"compression"`
}

type replicaView struct {
	Voters     int            `json:"voters"`
	Joint      bool           `json:"joint"`
	NodeID     string         `json:"node_id"`
	ShardID    string         `json:"shard_id"`
	ColumnID   string         `json:"column_id"`
	PID        int64          `json:"pid,string"`
	Revision   string         `json:"engine_revision"`
	Generation uint64         `json:"generation,string"`
	Ready      bool           `json:"ready"`
	Term       uint64         `json:"term,string"`
	LeaderID   string         `json:"leader_id"`
	HasQuorum  bool           `json:"has_quorum"`
	Applied    uint64         `json:"applied_offset,string"`
	Commit     uint64         `json:"commit_offset,string"`
	Recovery   uint64         `json:"recovery_offset,string"`
	Error      string         `json:"error,omitempty"`
	Build      string         `json:"build"`
	WantBuild  string         `json:"expected_build"`
	Metrics    *engineMetrics `json:"metrics"`
}

type pidChange struct {
	Before int64 `json:"before,string"`
	After  int64 `json:"after,string"`
}

type rolloutView struct {
	Joins       map[string]string `json:"joins,omitempty"`
	Generation  uint64            `json:"generation,string"`
	Revision    string            `json:"revision"`
	Phase       string            `json:"phase"`
	Done        uint32            `json:"completed"`
	Total       uint32            `json:"total"`
	FailedNode  string            `json:"failed_node_id,omitempty"`
	FailedShard string            `json:"failed_shard_id,omitempty"`
	Error       string            `json:"error,omitempty"`
}

type demoView struct {
	At                   time.Time                         `json:"at"`
	CoordinatorOK        bool                              `json:"coordinator_ok"`
	CurrentRevision      string                            `json:"current_revision"`
	JoiningColumn        string                            `json:"joining_column,omitempty"`
	Operation            *rolloutView                      `json:"operation"`
	Replicas             map[string]map[string]replicaView `json:"replicas"`
	Changes              map[string]map[string]pidChange   `json:"changes"`
	Restarts             map[string]map[string]pidChange   `json:"restarts"`
	HasBaseline          bool                              `json:"has_baseline"`
	ComparisonGeneration uint64                            `json:"comparison_generation,string"`
	Quorum               map[string]*bool                  `json:"quorum"`
	Settled              map[string]bool                   `json:"settled"`
	isolation            map[string]bool
}

func browseError(message string) string {
	// Status errors can contain process arguments, paths or dial addresses.
	// Use the cause from the status and keep raw diagnostics in clusterstat.
	if message == "" {
		return ""
	}
	switch msg := strings.ToLower(message); {
	case strings.Contains(msg, "did not become ready"):
		return "Движок не достиг границы восстановления"
	case strings.Contains(msg, "no quorum"), strings.Contains(msg, "writable leader"):
		return "Нет готового лидера с кворумом"
	case strings.Contains(msg, "permission denied"), strings.Contains(msg, "unauthenticated"):
		return "Ошибка авторизации или доступа"
	case strings.Contains(msg, "different manifest topology"), strings.Contains(msg, "revision"):
		return "Расхождение ревизий или топологии"
	case strings.Contains(msg, "executable file not found"), strings.Contains(msg, "no such file"):
		return "Файл для запуска или восстановления недоступен"
	case strings.Contains(msg, "connection refused"), strings.Contains(msg, "code = unavailable"):
		return "Сервис реплики недоступен"
	case strings.Contains(msg, "deadline exceeded"):
		return "Истекло время ожидания реплики"
	default:
		return "Ошибка движка или обновления · подробности в clusterstat"
	}
}

func readEngineMetrics(ctx context.Context, client *http.Client, endpoint string) *engineMetrics {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil
	}
	res, err := client.Do(req)
	if err != nil {
		return nil
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil
	}
	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(io.LimitReader(res.Body, 256<<10))
	if err != nil {
		return nil
	}
	gauge := func(name string) *float64 {
		points := families[name].GetMetric()
		if len(points) != 1 || points[0].GetGauge() == nil {
			return nil
		}
		v := points[0].GetGauge().GetValue()
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			return nil
		}
		return &v
	}
	m := &engineMetrics{
		Logical: gauge("kvengine_value_logical_bytes"), Stored: gauge("kvengine_value_stored_bytes"),
		MemoryLimit: gauge("kvengine_memory_limit_bytes"), RSS: gauge("process_resident_memory_bytes"),
	}
	if info := families["kvengine_build_info"].GetMetric(); len(info) == 1 && info[0].GetGauge().GetValue() == 1 {
		for _, label := range info[0].GetLabel() {
			switch label.GetName() {
			case "version":
				m.Version = label.GetValue()
			case "compression":
				m.Compression = label.GetValue()
			}
		}
	}
	return m
}

type rolloutHistory struct {
	seenCoordinator bool
	generation      uint64
	ready           map[replicaID]replicaView
	baseline        map[replicaID]replicaView
	changes         map[replicaID]pidChange
	restarts        map[replicaID]pidChange
}

func (h *rolloutHistory) observe(snapshot *demoView, expected int) {
	if h.ready == nil {
		h.ready = make(map[replicaID]replicaView)
		h.restarts = make(map[replicaID]pidChange)
	}
	if snapshot.CoordinatorOK {
		generation := uint64(0)
		if snapshot.Operation != nil {
			generation = snapshot.Operation.Generation
		}
		if !h.seenCoordinator || generation != h.generation {
			h.baseline = nil
			if h.seenCoordinator && generation == h.generation+1 && len(h.ready) == expected {
				h.baseline = make(map[replicaID]replicaView, len(h.ready))
				for id, r := range h.ready {
					h.baseline[id] = r
				}
			}
			h.changes = make(map[replicaID]pidChange)
		}
		h.seenCoordinator, h.generation = true, generation
		for node, replicas := range snapshot.Replicas {
			for shard, r := range replicas {
				if !r.Ready || r.PID <= 0 || r.Generation > generation {
					continue
				}
				id := replicaID{node, shard}
				prev := h.ready[id]
				base, baselineOK := h.baseline[id]
				if _, recorded := h.changes[id]; !recorded && baselineOK && r.Generation == generation &&
					r.Revision != base.Revision && r.PID != base.PID {
					h.changes[id] = pidChange{Before: base.PID, After: r.PID}
					delete(h.restarts, id)
				} else if prev.PID > 0 && prev.PID != r.PID && prev.Revision == r.Revision && prev.Generation == r.Generation {
					h.restarts[id] = pidChange{Before: prev.PID, After: r.PID}
				}
				// Retain the last ready PID through zero and unavailable samples.
				h.ready[id] = r
			}
		}
	}
	snapshot.ComparisonGeneration, snapshot.HasBaseline = h.generation, h.baseline != nil
	snapshot.Changes, snapshot.Restarts = groupPIDChanges(h.changes), groupPIDChanges(h.restarts)
}

func groupPIDChanges(changes map[replicaID]pidChange) map[string]map[string]pidChange {
	result := make(map[string]map[string]pidChange)
	for id, change := range changes {
		if result[id.node] == nil {
			result[id.node] = make(map[string]pidChange)
		}
		result[id.node][id.shard] = change
	}
	return result
}

func (d *finalDemo) observe(ctx context.Context, c *cluster) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	// Keep one idle HTTP connection per metrics endpoint between samples.
	transport.MaxIdleConns = max(transport.MaxIdleConns, len(d.metricsAddrs)+1)
	client := &http.Client{
		Timeout: time.Second, Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	defer client.CloseIdleConnections()
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	var previous *demoView
	var history rolloutHistory
	for {
		c.mu.Lock()
		drained := c.rate == 0 && c.activeLoad == 0
		c.mu.Unlock()
		if err := d.expandIfRequested(ctx, c); err != nil {
			c.mu.Lock()
			c.log("Could not prepare column: " + err.Error())
			c.mu.Unlock()
		}
		view := d.collect(ctx, client, previous)
		expected := len(d.revisions[view.CurrentRevision])
		if view.Operation != nil && len(view.Operation.Joins) > 0 && d.column != nil {
			expected = len(d.revisions[d.column.Current.Revision()])
		}
		history.observe(view, expected)
		c.mu.Lock()
		view.computeQuorumAndCatchUp(d, previous, c.nodes, drained && c.rate == 0 && c.activeLoad == 0)
		c.demoView = view
		c.mu.Unlock()
		previous = view
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (d *finalDemo) collect(ctx context.Context, client *http.Client, previous *demoView) *demoView {
	metrics := make([]*engineMetrics, len(d.metricsAddrs))
	ids := make([]replicaID, 0, len(d.metricsAddrs))
	for id := range d.metricsAddrs {
		ids = append(ids, id)
	}
	var calls sync.WaitGroup
	// Scrape first and bracket metrics between ready status samples of the same
	// process. A replacement during the scrape leaves its metrics unknown.
	for i, id := range ids {
		if previous == nil || !previous.Replicas[id.node][id.shard].Ready {
			continue
		}
		endpoint := "http://" + d.metricsAddrs[id] + "/metrics"
		if d.metricsURL != nil {
			endpoint = d.metricsURL(id)
		}
		calls.Go(func() { metrics[i] = readEngineMetrics(ctx, client, endpoint) })
	}
	calls.Wait()
	var coordinator *replv1.GetManifestStatusResponse
	nodes := make([]*replv1.GetManifestStatusResponse, len(d.base.Nodes))
	calls.Go(func() {
		status, err := getManifestStatus(ctx, client, d.statAddress, "")
		if err == nil {
			coordinator = status
		}
	})
	for i, node := range d.base.Nodes {
		calls.Go(func() {
			status, err := getManifestStatus(ctx, client, d.statAddress, node.ID)
			if err == nil {
				nodes[i] = status
			}
		})
	}
	calls.Wait()
	view := &demoView{At: time.Now(), Replicas: make(map[string]map[string]replicaView), isolation: make(map[string]bool)}
	if d.column != nil && coordinator.GetOperation().GetRevision() == d.column.Desired.Revision() {
		view.JoiningColumn = d.column.Column
	}
	if view.JoiningColumn == "" && previous != nil && previous.Operation != nil &&
		previous.Operation.Revision == coordinator.GetOperation().GetRevision() {
		view.JoiningColumn = previous.JoiningColumn
	}
	if coordinator.GetNodeId() == d.base.Coordinator() && d.matchesLayout(coordinator.GetTopologyRevision()) {
		view.CoordinatorOK, view.CurrentRevision = true, coordinator.GetCurrentRevision()
		if op := coordinator.GetOperation(); op != nil {
			view.Operation = &rolloutView{
				Joins: make(map[string]string), Generation: op.GetGeneration(), Revision: op.GetRevision(),
				Phase: strings.TrimPrefix(op.GetPhase().String(), "MANIFEST_OPERATION_PHASE_"),
				Done:  op.GetCompleted(), Total: op.GetTotal(), FailedNode: op.GetFailedNodeId(),
				FailedShard: op.GetFailedShardId(), Error: browseError(op.GetError()),
			}
			for id, phase := range op.ShardJoins {
				view.Operation.Joins[id] = strings.TrimPrefix(phase.String(), "JOIN_PHASE_")
			}
		}
	}
	for i, node := range d.base.Nodes {
		status := nodes[i]
		if status.GetNodeId() != node.ID || !d.matchesLayout(status.GetTopologyRevision()) {
			continue
		}
		if status.GetDemoIsolationAvailable() {
			view.isolation[node.ID] = status.GetDemoIsolated()
		}
		rows := make(map[string]replicaView)
		for _, status := range status.GetReplicas() {
			shard := status.GetShardId()
			id := replicaID{node.ID, shard}
			if d.columns[id] != status.GetColumnId() || d.columns[id] == "" {
				continue
			}
			r := replicaView{
				NodeID: node.ID, ShardID: shard, ColumnID: status.GetColumnId(), PID: status.GetPid(),
				Revision: status.GetEngineRevision(), Generation: status.GetGeneration(), Ready: status.GetReady(),
				Voters: len(status.CommittedVoters), Joint: status.Joint, Term: status.GetTerm(), LeaderID: status.GetLeaderId(), HasQuorum: status.GetHasQuorum(),
				Applied: status.GetAppliedOffset(), Commit: status.GetCommitOffset(), Recovery: status.GetRecoveryOffset(),
				Error: browseError(status.GetError()),
			}
			r.WantBuild = d.builds[id][r.Revision]
			if r.Ready {
				r.Build = r.WantBuild
			} else if previous != nil {
				prev := previous.Replicas[id.node][id.shard]
				if r.PID > 0 && prev.PID == r.PID {
					r.Build = prev.Build
				}
			}
			rows[shard] = r
		}
		view.Replicas[node.ID] = rows
	}
	for i, id := range ids {
		if metrics[i] == nil || previous == nil {
			continue
		}
		r, prev := view.Replicas[id.node][id.shard], previous.Replicas[id.node][id.shard]
		if r.Ready && prev.Ready && r.PID > 0 && r.PID == prev.PID && r.Revision == prev.Revision {
			r.Metrics = metrics[i]
			view.Replicas[id.node][id.shard] = r
		}
	}
	return view
}

func (s *demoView) computeQuorumAndCatchUp(d *finalDemo, previous *demoView, nodes []node, drained bool) {
	stopped := make(map[string]bool)
	isolated := make(map[string]bool)
	for i := range nodes {
		if nodes[i].Isolated {
			isolated[nodes[i].Name] = true
		}
		if !nodes[i].Running {
			stopped[nodes[i].Name] = true
			delete(s.Replicas, nodes[i].Name)
		}
	}
	s.Quorum, s.Settled = make(map[string]*bool), make(map[string]bool)
	for _, shard := range d.base.Shards {
		settled, all := drained && previous != nil, true
		var highestTerm, boundary uint64
		for _, member := range shard.Replicas {
			r := s.Replicas[member.NodeID][shard.ID]
			boundary = max(boundary, r.Applied, r.Commit, r.Recovery)
			// A blocked node can campaign into a higher term without reaching
			// the connected voters. Use reports from the connected component.
			if !isolated[member.NodeID] {
				highestTerm = max(highestTerm, r.Term)
			}
			all = all && (r.NodeID != "" || stopped[member.NodeID])
		}
		quorum := false
		for _, member := range shard.Replicas {
			r := s.Replicas[member.NodeID][shard.ID]
			if !isolated[member.NodeID] && r.Term == highestTerm && r.LeaderID == member.NodeID && r.HasQuorum {
				quorum = true
			}
			if settled {
				before := previous.Replicas[member.NodeID][shard.ID]
				settled = r.Ready && r.Applied == boundary && before.Applied == boundary && before.PID == r.PID
			}
		}
		if quorum || all {
			s.Quorum[shard.ID] = &quorum
		}
		s.Settled[shard.ID] = settled && quorum
	}
}
