package config

import (
	"flag"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
)

type ComponentType string

const (
	TypeKVEngine ComponentType = "kv-engine"
	TypeRepl     ComponentType = "repl"
)

type Component struct {
	ShardID        string
	NodeID         string
	Type           ComponentType
	Address        string
	MetricsAddress string
}

type Config struct {
	ManifestPath  string
	WatchPath     string
	Topology      *manifest.Manifest
	ClusterID     string
	CoordinatorID string
	Listen        string
	PollInterval  time.Duration
	CheckTimeout  time.Duration
	PrometheusURL string
	Components    []Component
}

func Load() (*Config, error) {
	return LoadArgs(os.Args[1:])
}

func LoadArgs(args []string) (*Config, error) {
	cfg := &Config{}

	flags := flag.NewFlagSet("clusterstat", flag.ContinueOnError)
	flags.StringVar(&cfg.ManifestPath, "manifest", "./cluster.yaml", "path to cluster yaml manifest")
	flags.StringVar(&cfg.WatchPath, "watch-manifest", "", "approved topology changes")
	flags.StringVar(&cfg.Listen, "listen", "127.0.0.1:8080", "HTTP listen address")
	flags.DurationVar(&cfg.PollInterval, "poll-interval", 2*time.Second, "how often to poll health")
	flags.DurationVar(&cfg.CheckTimeout, "check-timeout", 1*time.Second, "timeout for one health check")
	flags.StringVar(&cfg.PrometheusURL, "prometheus-url", "", "Prometheus base URL (e.g. http://prometheus:9090); empty disables metrics API")
	if err := flags.Parse(args); err != nil {
		return nil, err
	}
	if flags.NArg() != 0 {
		return nil, fmt.Errorf("unexpected arguments: %s", strings.Join(flags.Args(), " "))
	}

	if cfg.PollInterval <= 0 {
		return nil, fmt.Errorf("poll-interval must be positive, got %s", cfg.PollInterval)
	}
	if cfg.CheckTimeout <= 0 {
		return nil, fmt.Errorf("check-timeout must be positive, got %s", cfg.CheckTimeout)
	}

	topology, err := manifest.Load(cfg.ManifestPath)
	if err != nil {
		return nil, err
	}
	cfg.Topology = topology
	cfg.ClusterID, cfg.CoordinatorID = topology.ClusterID, topology.Coordinator()
	cfg.Components = Components(topology)
	return cfg, nil
}

func Components(topology *manifest.Manifest) []Component {
	var components []Component
	for _, node := range topology.Nodes {
		components = append(components, Component{NodeID: node.ID, Type: TypeRepl, Address: node.Repl.ConnectAddr})
	}
	for _, shard := range topology.Shards {
		for _, replica := range shard.Replicas {
			components = append(components, Component{NodeID: replica.NodeID, ShardID: shard.ID, Type: TypeKVEngine,
				Address: replica.Engine.ConnectAddr, MetricsAddress: metricsAddress(replica.Engine)})
		}
	}

	return components
}

// The advertised engine hostname is reachable from clusterstat in Compose.
// The listen flag supplies the port, and may use an unspecified bind address.
func metricsAddress(engine manifest.Engine) string {
	host, _, err := net.SplitHostPort(engine.ConnectAddr)
	if err != nil {
		return ""
	}
	for i, arg := range engine.Command {
		if arg == "--metrics-listen" && i+1 < len(engine.Command) {
			_, port, err := net.SplitHostPort(engine.Command[i+1])
			number, numberErr := strconv.Atoi(port)
			if err == nil && numberErr == nil && number > 0 && number <= 65535 {
				return net.JoinHostPort(host, port)
			}
		}
	}
	return ""
}
