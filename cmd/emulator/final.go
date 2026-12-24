//go:build unix

package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	kvv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/kv/v1"
	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"github.com/kirillidk/distributed-kv-storage/api/manifestauth"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/protobuf/encoding/protojson"
)

const manifestTokenEnv = manifestauth.TokenEnv

type replicaID struct {
	node, shard string
}

type finalDemo struct {
	startupTimeout time.Duration
	column         *manifest.ColumnAdditionPlan
	stat           *demoProcess
	statAddress    string
	dataDir        string
	base           *manifest.Manifest
	layout         string
	metricsAddrs   map[replicaID]string
	metricsURL     func(replicaID) string
	columns        map[replicaID]string
	builds         map[replicaID]map[string]string
	revisions      map[string]map[replicaID]string
}

func (d *finalDemo) configure(path string, options *clusterOptions) error {
	if !options.directPeers || options.proxyAddress == "" {
		return errors.New("--final requires --direct-peers and --proxy-address")
	}

	base, err := manifest.Load(path)
	if err != nil {
		return err
	}
	d.base, d.layout = base, base.TopologyRevision()
	d.metricsAddrs = make(map[replicaID]string)
	d.columns = make(map[replicaID]string)
	d.builds = make(map[replicaID]map[string]string)
	if len(base.Shards) != 3 {
		return errors.New("final demo requires three shards")
	}
	for _, shard := range base.Shards {
		if len(shard.Replicas) != 3 {
			return fmt.Errorf("final demo requires three replicas of %s", shard.ID)
		}
	}
	d.revisions = make(map[string]map[replicaID]string)
	options.endpoints = []string{options.proxyAddress, d.statAddress}
	metrics := make(map[string]replicaID)
	dir := filepath.Dir(path)
	files := []string{path, filepath.Join(dir, "selected.yaml"), filepath.Join(dir, "column.yaml")}
	candidate := filepath.Join(dir, "with-d.yaml")
	if _, err := os.Stat(candidate); err == nil {
		files = append(files, candidate)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	for _, filename := range files {
		m, err := manifest.Load(filename)
		if err != nil {
			return err
		}
		if filename == candidate {
			column, err := manifest.Load(files[2])
			if err != nil {
				return err
			}
			d.column, err = manifest.ColumnAddition(column, m)
			if err != nil {
				return err
			}
			for _, node := range d.column.Nodes {
				if node.Repl.ConnectAddr != node.Repl.ListenAddr {
					return errors.New("demo learner requires a local repl address")
				}
				options.endpoints = append(options.endpoints, node.Repl.ConnectAddr)
			}
			for _, add := range d.column.Added {
				options.endpoints = append(options.endpoints, add.Replica.Engine.ConnectAddr)
			}
			options.column = m
		} else if _, err := manifest.Plan(base, m); err != nil {
			return fmt.Errorf("final demo manifest %s: %w", filename, err)
		}
		if err := d.register(m, options, metrics); err != nil {
			return err
		}
	}

	if err := os.MkdirAll(d.dataDir, 0700); err != nil {
		return err
	}
	options.stateDir = filepath.Join(d.dataDir, "repl-state")
	options.manifestToken, err = loadOrCreateToken(filepath.Join(d.dataDir, "manifest-token"))
	return err
}

func (d *finalDemo) register(m *manifest.Manifest, options *clusterOptions, metrics map[string]replicaID) error {
	engines := make(map[replicaID]string)
	for _, shard := range m.Shards {
		for _, r := range shard.Replicas {
			id := replicaID{r.NodeID, shard.ID}
			engines[id] = r.Engine.Revision()
			d.columns[id] = r.Column()
			if d.builds[id] == nil {
				d.builds[id] = make(map[string]string)
			}
			d.builds[id][engines[id]] = finalBuild(r.Engine.Command)
			for i, arg := range r.Engine.Command {
				if i+1 == len(r.Engine.Command) {
					break
				}
				if arg != "--metrics-listen" {
					continue
				}
				addr := r.Engine.Command[i+1]
				_, port, err := net.SplitHostPort(addr)
				if err != nil {
					return fmt.Errorf("replica %s/%s metrics: %w", id.node, id.shard, err)
				}
				if port == "0" {
					continue
				}
				if existing := d.metricsAddrs[id]; existing != "" && existing != addr {
					return fmt.Errorf("final demo metrics endpoint changed for %s/%s", id.node, id.shard)
				}
				d.metricsAddrs[id] = addr
				if other, exists := metrics[addr]; exists {
					if other != id {
						return fmt.Errorf("final demo replicas share metrics endpoint %s", addr)
					}
					continue
				}
				metrics[addr] = id
				options.endpoints = append(options.endpoints, addr)
			}
		}
	}
	d.revisions[m.Revision()] = engines
	return nil
}

// The known examples pair these flag values with named engine builds.
// Resolve the label for each replica's expanded revision at startup.
func finalBuild(command []string) string {
	var limit, compression string
	for i, arg := range command {
		if i+1 == len(command) {
			break
		}
		switch arg {
		case "--memory-limit-mib":
			limit = command[i+1]
		case "--value-compression":
			compression = command[i+1]
		}
	}
	switch {
	case limit == "64" && compression == "none":
		return "small"
	case limit == "128" && compression == "none":
		return "stable"
	case limit == "128" && compression == "flate":
		return "compressed"
	default:
		return ""
	}
}

// Publish the complete token atomically so concurrent launches share the same
// value and an interrupted first launch never leaves an empty token file.
func loadOrCreateToken(path string) (string, error) {
	if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
		file, err := os.CreateTemp(filepath.Dir(path), ".manifest-token-*")
		if err != nil {
			return "", err
		}
		defer os.Remove(file.Name())
		err = file.Chmod(0600)
		if err == nil {
			_, err = file.WriteString(rand.Text() + "\n")
		}
		if err == nil {
			err = file.Sync()
		}
		if err := errors.Join(err, file.Close()); err != nil {
			return "", err
		}
		if err := os.Link(file.Name(), path); err != nil && !errors.Is(err, os.ErrExist) {
			return "", err
		}
	} else if err != nil {
		return "", err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0600 {
		return "", fmt.Errorf("%s must be a regular file with permissions 0600", path)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	token := strings.TrimSpace(string(data))
	if token == "" {
		return "", fmt.Errorf("%s is empty", path)
	}
	return token, nil
}

type demoProcess struct {
	cmd  *exec.Cmd
	done chan struct{}
	err  error
}

func startDemoProcess(name string, args ...string) (*demoProcess, error) {
	path, err := binary(name)
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(path, args...)
	cmd.Env = slices.DeleteFunc(os.Environ(), func(entry string) bool {
		return strings.HasPrefix(entry, manifestTokenEnv+"=")
	})
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start %s: %w", name, err)
	}
	p := &demoProcess{cmd: cmd, done: make(chan struct{})}
	go func() {
		p.err = cmd.Wait()
		close(p.done)
	}()
	return p, nil
}

func (p *demoProcess) exitError() error {
	if p.err != nil {
		return fmt.Errorf("%s exited: %w", filepath.Base(p.cmd.Path), p.err)
	}
	return fmt.Errorf("%s exited unexpectedly", filepath.Base(p.cmd.Path))
}

func (p *demoProcess) stop() {
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	timer := time.NewTimer(6 * time.Second)
	defer timer.Stop()
	select {
	case <-p.done:
	case <-timer.C:
		_ = p.cmd.Process.Kill()
		<-p.done
	}
}

func (d *finalDemo) waitReady(ctx context.Context, c *cluster, proxy *demoProcess) (*replv1.GetManifestStatusResponse, error) {
	timeout := d.startupTimeout
	if timeout == 0 {
		timeout = 45 * time.Second
	}
	wait, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	client := &http.Client{Timeout: time.Second}
	defer client.CloseIdleConnections()
	proxyHealth := health.NewHealthClient(c.writeConn)
	var last error
	for {
		select {
		case <-proxy.done:
			return nil, proxy.exitError()
		case <-d.stat.done:
			return nil, d.stat.exitError()
		case <-wait.Done():
			return nil, fmt.Errorf("final demo readiness: %w (last check: %v)", wait.Err(), last)
		default:
		}
		c.mu.Lock()
		for _, node := range c.nodes {
			if !node.Running {
				c.mu.Unlock()
				return nil, fmt.Errorf("repl %s exited during startup; see repl logs", node.Name)
			}
		}
		c.mu.Unlock()

		call, cancel := context.WithTimeout(wait, time.Second)
		status, err := proxyHealth.Check(call, &health.HealthCheckRequest{Service: kvv1.KVService_ServiceDesc.ServiceName})
		cancel()
		if err != nil || status.GetStatus() != health.HealthCheckResponse_SERVING {
			last = fmt.Errorf("proxy %s health is %s: %v", c.proxyAddress, status.GetStatus(), err)
		} else {
			if err := d.expandIfRequested(wait, c); err != nil {
				return nil, err
			}
			state, err := d.readyState(wait, client)
			if err == nil {
				return state, nil
			}
			if wait.Err() == nil {
				last = err
			}
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-wait.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
}

func getManifestStatus(ctx context.Context, client *http.Client, addr, node string) (*replv1.GetManifestStatusResponse, error) {
	endpoint := url.URL{Scheme: "http", Host: addr, Path: "/api/v1/manifest"}
	if node != "" {
		endpoint.RawQuery = url.Values{"node_id": {node}}.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%s returned %s: %s", endpoint.String(), resp.Status, strings.TrimSpace(string(body)))
	}
	var state replv1.GetManifestStatusResponse
	return &state, protojson.Unmarshal(body, &state)
}

// The coordinator reports the last fully applied revision. A resumed or failed
// rollout may have both current and desired engine settings on different nodes.
func (d *finalDemo) readyState(ctx context.Context, client *http.Client) (*replv1.GetManifestStatusResponse, error) {
	layout := d.base.TopologyRevision()
	checkNode := func(state *replv1.GetManifestStatusResponse, id string) error {
		if state.GetNodeId() != id || state.GetTopologyRevision() != layout {
			return fmt.Errorf("node %s returned ID %q and topology %q, expected topology %q", id, state.GetNodeId(), state.GetTopologyRevision(), layout)
		}
		return nil
	}
	replicas := make(map[replicaID]*replv1.ManifestReplicaStatus)
	for _, node := range d.base.Nodes {
		state, err := getManifestStatus(ctx, client, d.statAddress, node.ID)
		if err != nil {
			return nil, err
		}
		if err := checkNode(state, node.ID); err != nil {
			return nil, err
		}
		for _, r := range state.GetReplicas() {
			id := replicaID{node.ID, r.GetShardId()}
			if replicas[id] != nil {
				return nil, fmt.Errorf("duplicate replica status for %s/%s", id.node, id.shard)
			}
			replicas[id] = r
		}
	}
	state, err := getManifestStatus(ctx, client, d.statAddress, "")
	if err != nil {
		return nil, err
	}
	if err := checkNode(state, d.base.Coordinator()); err != nil {
		return nil, err
	}
	current := d.revisions[state.GetCurrentRevision()]
	if current == nil {
		return nil, fmt.Errorf("unknown applied revision %q from coordinator", state.GetCurrentRevision())
	}
	var desired map[replicaID]string
	if op := state.GetOperation(); op != nil {
		switch op.GetPhase() {
		case replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_COMPLETED:
			if state.GetCurrentRevision() != op.GetRevision() {
				return nil, fmt.Errorf("completed operation revision %q differs from applied revision %q", op.GetRevision(), state.GetCurrentRevision())
			}
		case replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_RUNNING:
			// All engines can be ready between batches, but the coordinator
			// cannot accept the next rollout until this one finishes.
			return nil, fmt.Errorf("rollout %s still running (%d/%d)", op.GetRevision(), op.GetCompleted(), op.GetTotal())
		case replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_FAILED:
			desired = d.revisions[op.GetRevision()]
			if desired == nil {
				return nil, fmt.Errorf("unknown rollout revision %q from coordinator", op.GetRevision())
			}
		default:
			return nil, fmt.Errorf("unexpected rollout phase %s", op.GetPhase())
		}
	}
	if len(replicas) != len(current) {
		return nil, fmt.Errorf("reported %d/%d replicas", len(replicas), len(current))
	}
	for _, shard := range d.base.Shards {
		leaders := 0
		for _, r := range shard.Replicas {
			id := replicaID{r.NodeID, shard.ID}
			row := replicas[id]
			if !row.GetReady() || row.GetPid() <= 0 || row.GetAppliedOffset() < row.GetRecoveryOffset() {
				return nil, fmt.Errorf("replica %s/%s recovering (PID %d, applied %d, recovery %d): %s",
					id.node, id.shard, row.GetPid(), row.GetAppliedOffset(), row.GetRecoveryOffset(), row.GetError())
			}
			if rev := row.GetEngineRevision(); rev != current[id] && (desired == nil || rev != desired[id]) {
				return nil, fmt.Errorf("replica %s/%s engine revision %q differs from coordinator state", id.node, id.shard, rev)
			}
			if row.GetColumnId() != r.Column() {
				return nil, fmt.Errorf("replica %s/%s returned column %q, expected %q", id.node, id.shard, row.GetColumnId(), r.Column())
			}
			if row.GetLeaderId() == r.NodeID && row.GetHasQuorum() {
				leaders++
			}
		}
		if leaders != 1 {
			return nil, fmt.Errorf("shard %s has %d ready leaders with quorum", shard.ID, leaders)
		}
	}
	return state, nil
}

func (d *finalDemo) printReady(host string, state *replv1.GetManifestStatusResponse) {
	if op := state.GetOperation(); op.GetPhase() == replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_FAILED {
		log.Printf("Rollout failed on %s/%s: %s. Inspect http://%s/#replicas and retry the same apply", op.GetFailedNodeId(), op.GetFailedShardId(), op.GetError(), host)
	} else {
		n := len(d.revisions[state.CurrentRevision])
		log.Printf("Final demo ready (%d/%d replicas): http://%s/#replicas", n, n, host)
	}
	log.Printf("clusterstat: http://%s/", d.statAddress)
	log.Printf("Current manifest revision %s", state.GetCurrentRevision())
	if op := state.GetOperation(); op != nil {
		log.Printf("Rollout %s, generation %d, %s (%d/%d)", op.GetRevision(), op.GetGeneration(), op.GetPhase(), op.GetCompleted(), op.GetTotal())
	}
}
