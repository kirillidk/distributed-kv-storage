// Package docker renders and operates a local Compose project.
package docker

import (
	"crypto/sha256"
	"fmt"
	"net"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/kirillidk/distributed-kv-storage/api/manifestauth"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"gopkg.in/yaml.v3"
)

const (
	Proxy         = "grpc-proxy"
	Clusterstat   = "clusterstat"
	OwnerLabel    = "kvctl.owner"
	OwnerEnv      = "KVCTL_COMPOSE_OWNER"
	TokenEnv      = manifestauth.TokenEnv
	ApprovalEnv   = "KVCTL_MANIFEST_APPROVAL"
	Current       = "/etc/kv/cluster.yaml"
	Pending       = "/etc/kv/pending.yaml"
	Topology      = "/etc/kv/topology.yaml"
	IsolationFile = "/tmp/kvctl-raft-isolated"
	wal           = "/var/lib/repl"
	logs          = "/var/log/distributed-kv"
	state         = wal + "/manifest-state"
)

type Options struct {
	Context                    string
	ProxyPort, ClusterstatPort int
	Learners                   map[string]bool
	LearnerManifest            string
}

func (o Options) WithDefaults() Options {
	if o.ProxyPort == 0 {
		o.ProxyPort = 9000
	}
	if o.ClusterstatPort == 0 {
		o.ClusterstatPort = 8080
	}
	return o
}

type config struct {
	Name     string              `yaml:"name"`
	Services map[string]service  `yaml:"services"`
	Volumes  map[string]resource `yaml:"volumes"`
	Networks map[string]resource `yaml:"networks"`
}

type resource struct {
	Labels map[string]string `yaml:"labels"`
}

type service struct {
	Image       string                `yaml:"image"`
	Build       *build                `yaml:"build,omitempty"`
	Command     []string              `yaml:"command"`
	Environment []string              `yaml:"environment,omitempty"`
	Volumes     []string              `yaml:"volumes"`
	Ports       []string              `yaml:"ports,omitempty"`
	Networks    map[string]attachment `yaml:"networks"`
	Labels      map[string]string     `yaml:"labels"`
	StopGrace   string                `yaml:"stop_grace_period,omitempty"`
	DependsOn   []string              `yaml:"depends_on,omitempty"`
}

type build struct {
	Context string            `yaml:"context"`
	Target  string            `yaml:"target"`
	Labels  map[string]string `yaml:"labels"`
}

type attachment struct {
	Aliases []string `yaml:"aliases,omitempty"`
}

func ProjectName(id string) string {
	h := sha256.Sum256([]byte(id))
	return fmt.Sprintf("kvctl-%x", h[:10])
}

func NodeService(id string) string {
	h := sha256.Sum256([]byte(id))
	return fmt.Sprintf("node-%x", h[:8])
}

func Images(project string) []string {
	return []string{project + "-node:local", project + "-" + Proxy + ":local", project + "-" + Clusterstat + ":local"}
}

var labelPattern = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

func dnsName(addr string) (string, error) {
	host, _, err := net.SplitHostPort(addr)
	host = strings.ToLower(host)
	if err != nil || net.ParseIP(host) != nil || host == "localhost" {
		return "", fmt.Errorf("expected an advertised Docker DNS name, got %q", addr)
	}
	for _, label := range strings.Split(host, ".") {
		if !labelPattern.MatchString(label) {
			return "", fmt.Errorf("invalid Docker DNS name %q", host)
		}
	}
	return host, nil
}

func inVolume(p, mount string) bool {
	return path.IsAbs(p) && (path.Clean(p) == mount || strings.HasPrefix(path.Clean(p), mount+"/"))
}

func Render(m *manifest.Manifest, options Options) ([]byte, error) {
	if err := m.Validate(); err != nil {
		return nil, err
	}
	o := options.WithDefaults()
	if o.ProxyPort < 1 || o.ProxyPort > 65535 || o.ClusterstatPort < 1 || o.ClusterstatPort > 65535 || o.ProxyPort == o.ClusterstatPort {
		return nil, fmt.Errorf("proxy and clusterstat require distinct host ports between 1 and 65535")
	}
	context, err := filepath.Abs(o.Context)
	if err != nil {
		return nil, err
	}
	mapped := m.Canonical()
	project := ProjectName(m.ClusterID)
	images := Images(project)
	labels := map[string]string{OwnerLabel: "${" + OwnerEnv + ":-offline}"}
	result := config{
		Name: project, Services: make(map[string]service), Volumes: make(map[string]resource),
		Networks: map[string]resource{"cluster": {Labels: labels}},
	}
	owners := map[string]string{Proxy: Proxy, Clusterstat: Clusterstat}
	names := make([]string, 0, len(mapped.Nodes))
	for _, node := range mapped.Nodes {
		name := NodeService(node.ID)
		if prior, exists := owners[name]; exists {
			return nil, fmt.Errorf("Compose service name collision between %q and %q", prior, node.ID)
		}
		owners[name] = node.ID
		names = append(names, name)
	}
	claim := func(node, field, addr string) (string, error) {
		host, err := dnsName(addr)
		if err != nil {
			return "", fmt.Errorf("node %q %s: %w", node, field, err)
		}
		if owner, exists := owners[host]; exists && owner != node {
			return "", fmt.Errorf("node %q %s: DNS alias %q belongs to %q", node, field, host, owner)
		}
		owners[host] = node
		return host, nil
	}
	const configMount = "./config:/etc/kv:ro"
	for i, node := range mapped.Nodes {
		name := names[i]
		host, listenPort, _ := net.SplitHostPort(node.Repl.ListenAddr)
		_, connectPort, _ := net.SplitHostPort(node.Repl.ConnectAddr)
		if host != "0.0.0.0" || listenPort != connectPort {
			return nil, fmt.Errorf("node %q repl.listen_addr must bind 0.0.0.0 on the advertised port", node.ID)
		}
		if !inVolume(node.Repl.LogDir, logs) {
			return nil, fmt.Errorf("node %q repl.log_dir must be under %s", node.ID, logs)
		}
		alias, err := claim(node.ID, "repl.connect_addr", node.Repl.ConnectAddr)
		if err != nil {
			return nil, err
		}
		aliases := []string{alias}
		seen := map[string]bool{alias: true}
		ports := map[string]bool{listenPort: true}
		grace := 15 * time.Second
		for _, r := range mapped.LocalReplicas(node.ID) {
			if r.DataDir == wal || !inVolume(r.DataDir, wal) || inVolume(r.DataDir, state) {
				return nil, fmt.Errorf("node %q shard %q data_dir must be under %s outside %s", node.ID, r.Shard.ShardID, wal, state)
			}
			field := fmt.Sprintf("shard %q engine.connect_addr", r.Shard.ShardID)
			host, err := claim(node.ID, field, r.Engine.ConnectAddr)
			if err != nil {
				return nil, err
			}
			if !seen[host] {
				aliases = append(aliases, host)
				seen[host] = true
			}
			_, port, _ := net.SplitHostPort(r.Engine.ConnectAddr)
			if ports[port] {
				return nil, fmt.Errorf("node %q %s: port %s is already used in the container", node.ID, field, port)
			}
			ports[port] = true
			if r.Engine.ShutdownTimeout.Duration > grace-5*time.Second {
				grace = r.Engine.ShutdownTimeout.Duration + 5*time.Second
			}
		}
		command := []string{"--manifest", Current, "--node-id", node.ID, "--state-dir", state, "--watch-manifest", Topology}
		if o.Learners[node.ID] {
			command = []string{"--learner", "--manifest", o.LearnerManifest, "--node-id", node.ID, "--state-dir", state, "--watch-manifest", Topology}
		}
		s := service{
			Image: images[0], Command: command,
			Environment: []string{TokenEnv, "KVCTL_DEMO_ISOLATION_FILE=" + IsolationFile}, StopGrace: grace.String(),
			Volumes:  []string{configMount, name + "-data:" + wal, name + "-logs:" + logs},
			Networks: map[string]attachment{"cluster": {Aliases: aliases}}, Labels: labels,
		}
		if i == 0 {
			s.Build = &build{Context: context, Target: "node", Labels: labels}
		}
		result.Services[name] = s
		result.Volumes[name+"-data"] = resource{Labels: labels}
		result.Volumes[name+"-logs"] = resource{Labels: labels}
	}
	for i, item := range []struct {
		name                    string
		hostPort, containerPort int
	}{
		{Proxy, o.ProxyPort, 9000},
		{Clusterstat, o.ClusterstatPort, 8080},
	} {
		result.Services[item.name] = service{
			Image: images[i+1], Build: &build{Context: context, Target: item.name, Labels: labels}, DependsOn: names,
			Command: []string{"--manifest", Current, "--watch-manifest", Topology, "--listen", fmt.Sprintf("0.0.0.0:%d", item.containerPort)},
			Ports:   []string{fmt.Sprintf("127.0.0.1:%d:%d", item.hostPort, item.containerPort)},
			Volumes: []string{configMount}, Networks: map[string]attachment{"cluster": {}}, Labels: labels,
		}
	}
	stat := result.Services[Clusterstat]
	stat.Environment = []string{"KVCTL_DEMO_REPLICA_READS=1"}
	result.Services[Clusterstat] = stat
	return yaml.Marshal(result)
}
