package repl

import (
	"fmt"

	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
)

func learnerManifest(config LearnerConfig) (*manifest.Manifest, error) {
	if config.ClusterID == "" || config.ShardID == "" || config.NodeID == "" || config.ReplListen == "" ||
		config.ReplConnect == "" || config.DataDir == "" || len(config.Source) == 0 || len(config.Voters) == 0 {
		return nil, fmt.Errorf("incomplete learner configuration")
	}
	nodes := make([]manifest.Node, 0, len(config.Source)+1)
	replicas := make([]manifest.Replica, 0, len(config.Source)+1)
	for i, peer := range config.Source {
		if peer.ID == "" || peer.ReplAddr == "" {
			return nil, fmt.Errorf("invalid source peer")
		}
		nodes = append(nodes, manifest.Node{ID: peer.ID, Repl: manifest.Repl{ListenAddr: peer.ReplAddr, ConnectAddr: peer.ReplAddr}})
		replicas = append(replicas, manifest.Replica{
			NodeID: peer.ID, ColumnID: peer.ID, DataDir: fmt.Sprintf("%s/source-%d", config.DataDir, i),
			Engine: manifest.Engine{ConnectAddr: fmt.Sprintf("127.0.0.1:%d", 1+i), Command: []string{"true"},
				RestartDelay: manifest.Duration{Duration: 1}, ShutdownTimeout: manifest.Duration{Duration: 1}},
		})
	}
	nodes = append(nodes, manifest.Node{ID: config.NodeID, Repl: manifest.Repl{ListenAddr: config.ReplListen, ConnectAddr: config.ReplConnect}})
	replicas = append(replicas, manifest.Replica{NodeID: config.NodeID, ColumnID: config.NodeID, DataDir: config.DataDir, Engine: config.Engine})
	return &manifest.Manifest{Version: 1, ClusterID: config.ClusterID, Nodes: nodes,
		Shards: []manifest.Shard{{ID: config.ShardID, Replicas: replicas}}}, nil
}
