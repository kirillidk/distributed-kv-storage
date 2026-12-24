package deploy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	kvv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/kv/v1"
	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"github.com/kirillidk/distributed-kv-storage/internal/deploy/docker"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/protobuf/encoding/protojson"
)

const (
	running   = replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_RUNNING
	completed = replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_COMPLETED
	failed    = replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_FAILED
)

var localHTTP = &http.Client{
	Timeout:       time.Second,
	Transport:     &http.Transport{},
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

func (p *project) get(ctx context.Context, endpoint string) ([]byte, error) {
	r, err := http.NewRequestWithContext(ctx, http.MethodGet, p.state.StatURL()+endpoint, nil)
	if err != nil {
		return nil, err
	}
	resp, err := localHTTP.Do(r)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%s returned %s", endpoint, resp.Status)
	}
	return io.ReadAll(io.LimitReader(resp.Body, 1<<20))
}

func (p *project) manifestStatus(ctx context.Context, m *manifest.Manifest, node string) (*replv1.GetManifestStatusResponse, error) {
	query := ""
	if node != "" {
		query = "?" + url.Values{"node_id": {node}}.Encode()
	} else {
		node = m.Coordinator()
	}
	data, err := p.get(ctx, "/api/v1/manifest"+query)
	if err != nil {
		return nil, err
	}
	result := &replv1.GetManifestStatusResponse{}
	if err := protojson.Unmarshal(data, result); err != nil {
		return nil, err
	}
	layout := result.GetTopologyRevision()
	validLayout := layout == m.TopologyRevision()
	if !validLayout && p.state.PendingRevision != "" {
		if pending, err := p.manifest(pendingFile); err == nil {
			validLayout = pending.Revision() == p.state.PendingRevision && pending.TopologyRevision() == layout
		}
	}
	if result.GetNodeId() != node || !validLayout {
		return nil, fmt.Errorf("clusterstat status for %q has an unexpected node ID or topology", node)
	}
	return result, nil
}

type readiness struct {
	Ready, Engines int
	Leaders        map[string]string
	Issues         []string
}

func (p *project) inspectReplicas(ctx context.Context, m *manifest.Manifest) readiness {
	report := readiness{Leaders: make(map[string]string)}
	terms := make(map[string]uint64)
	type observation struct {
		node string
		row  *replv1.ManifestReplicaStatus
	}
	var rows []observation
	for _, node := range m.Nodes {
		replicas := m.LocalReplicas(node.ID)
		report.Engines += len(replicas)
		status, err := p.manifestStatus(ctx, m, node.ID)
		if err != nil {
			report.Issues = append(report.Issues, fmt.Sprintf("%s: %v", node.ID, err))
			continue
		}
		found := make(map[string]*replv1.ManifestReplicaStatus)
		if len(status.GetReplicas()) != len(replicas) {
			report.Issues = append(report.Issues, fmt.Sprintf("%s: unexpected replica count", node.ID))
		}
		for _, row := range status.GetReplicas() {
			found[row.GetShardId()] = row
		}
		for _, r := range replicas {
			id := r.Shard.ShardID
			row := found[id]
			if row == nil || row.GetColumnId() != r.Column() {
				report.Issues = append(report.Issues, fmt.Sprintf("%s/%s: missing replica or unexpected column", id, node.ID))
				continue
			}
			rows = append(rows, observation{node.ID, row})
			terms[id] = max(terms[id], row.GetTerm())
			if row.GetReady() && row.GetAppliedOffset() >= row.GetRecoveryOffset() {
				report.Ready++
			} else {
				report.Issues = append(report.Issues, fmt.Sprintf("%s/%s: recovering (applied=%d required=%d)", id, node.ID, row.GetAppliedOffset(), row.GetRecoveryOffset()))
			}
		}
	}
	votes := make(map[string]int)
	for _, item := range rows {
		r, id := item.row, item.row.GetShardId()
		if r.GetTerm() == terms[id] && r.GetLeaderId() == item.node && r.GetHasQuorum() && r.GetReady() {
			report.Leaders[id] = item.node
			votes[id]++
		}
	}
	for _, shard := range m.Shards {
		if votes[shard.ID] != 1 {
			delete(report.Leaders, shard.ID)
			report.Issues = append(report.Issues, fmt.Sprintf("%s: no confirmed ready leader with quorum", shard.ID))
		}
	}
	return report
}

func (p *project) waitReady(ctx context.Context, m *manifest.Manifest) (readiness, error) {
	conn, err := grpc.NewClient(p.state.ProxyAddress(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return readiness{}, err
	}
	defer conn.Close()
	client := health.NewHealthClient(conn)
	var last error
	for ctx.Err() == nil {
		report, err := p.probe(ctx, m, client)
		if err == nil {
			return report, nil
		}
		last = err
		select {
		case <-ctx.Done():
		case <-time.After(350 * time.Millisecond):
		}
	}
	return readiness{}, fmt.Errorf("cluster readiness: %w (last check: %v)", ctx.Err(), last)
}

func (p *project) probe(ctx context.Context, m *manifest.Manifest, client health.HealthClient) (readiness, error) {
	containers, err := p.docker.Containers(ctx)
	if err != nil {
		return readiness{}, err
	}
	expected := []string{docker.Proxy, docker.Clusterstat}
	for _, n := range m.Nodes {
		expected = append(expected, docker.NodeService(n.ID))
	}
	for _, service := range expected {
		if containers[service] != "running" {
			return readiness{}, fmt.Errorf("%s is not running (%s)", service, containers[service])
		}
	}
	if _, err := p.get(ctx, "/healthz"); err != nil {
		return readiness{}, err
	}
	call, cancel := context.WithTimeout(ctx, time.Second)
	res, err := client.Check(call, &health.HealthCheckRequest{Service: kvv1.KVService_ServiceDesc.ServiceName})
	cancel()
	if err != nil || res.GetStatus() != health.HealthCheckResponse_SERVING {
		return readiness{}, fmt.Errorf("proxy is not serving: %v", err)
	}
	remote, err := p.manifestStatus(ctx, m, "")
	if err != nil {
		return readiness{}, err
	}
	m, err = p.reconcile(m, remote)
	if err != nil {
		return readiness{}, err
	}
	if remote.GetOperation().GetPhase() == running {
		return readiness{}, errors.New("manifest rollout is running")
	}
	report := p.inspectReplicas(ctx, m)
	if len(report.Issues) > 0 {
		return report, errors.New(strings.Join(report.Issues, "; "))
	}
	return report, nil
}

func (s *Store) Status(ctx context.Context, id string, out io.Writer) error {
	return s.withProject(ctx, id, false, func(p *project) error {
		if err := p.checkFiles(); err != nil {
			return err
		}
		fmt.Fprintf(out, "cluster=%s proxy=%s clusterstat=%s\n", id, p.state.ProxyAddress(), p.state.StatURL())
		containers, err := p.docker.Containers(ctx)
		if err != nil {
			return err
		}
		if len(containers) == 0 {
			fmt.Fprintf(out, "stopped revision=%s\n", p.state.CurrentRevision)
			return nil
		}
		names := make([]string, 0, len(containers))
		for name := range containers {
			names = append(names, name)
		}
		sort.Strings(names)
		m, err := p.manifest(currentFile)
		if err != nil {
			return err
		}
		for _, node := range m.Nodes {
			name := docker.NodeService(node.ID)
			if state, ok := containers[name]; ok {
				fmt.Fprintf(out, "node=%s container=%s state=%s\n", node.ID, name, state)
			} else {
				fmt.Fprintf(out, "node=%s container=%s state=missing\n", node.ID, name)
			}
		}
		for _, name := range names {
			if name == docker.Proxy || name == docker.Clusterstat {
				fmt.Fprintf(out, "container=%s state=%s\n", name, containers[name])
			}
		}
		remote, err := p.manifestStatus(ctx, m, "")
		if err != nil {
			return fmt.Errorf("coordinator unavailable: %w", err)
		}
		fmt.Fprintf(out, "current_revision=%s\n", remote.GetCurrentRevision())
		if op := remote.GetOperation(); op != nil {
			fmt.Fprintf(out, "generation=%d phase=%s progress=%d/%d target=%s\n", op.GetGeneration(), strings.TrimPrefix(op.GetPhase().String(), "MANIFEST_OPERATION_PHASE_"), op.GetCompleted(), op.GetTotal(), op.GetRevision())
			if op.GetPhase() == failed {
				fmt.Fprintf(out, "failed_node=%q failed_shard=%q error=%s\n", op.GetFailedNodeId(), op.GetFailedShardId(), op.GetError())
			}
		}
		m, err = p.reconcile(m, remote)
		if err != nil {
			return err
		}
		report := p.inspectReplicas(ctx, m)
		for _, shard := range m.SortedShards() {
			fmt.Fprintf(out, "shard=%s leader=%s\n", shard.ID, report.Leaders[shard.ID])
		}
		fmt.Fprintf(out, "ready=%d/%d shards_with_leader=%d/%d\n", report.Ready, report.Engines, len(report.Leaders), len(m.Shards))
		for _, issue := range report.Issues {
			fmt.Fprintf(out, "issue: %s\n", issue)
		}
		return nil
	})
}
