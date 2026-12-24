package docker

import (
	"testing"

	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestRenderCompose(t *testing.T) {
	m, err := manifest.Load("../testdata/compose.yaml")
	require.NoError(t, err)
	options := Options{Context: t.TempDir(), ProxyPort: 19000, ClusterstatPort: 18080}
	raw, err := Render(m, options)
	require.NoError(t, err)
	again, err := Render(m, options)
	require.NoError(t, err)
	require.Equal(t, raw, again)
	var c config
	require.NoError(t, yaml.Unmarshal(raw, &c))
	require.Len(t, c.Services, 5)
	require.Len(t, c.Volumes, 6)
	require.Len(t, c.Networks, 1)
	require.Equal(t, []string{"127.0.0.1:19000:9000"}, c.Services[Proxy].Ports)
	require.Equal(t, []string{"127.0.0.1:18080:8080"}, c.Services[Clusterstat].Ports)
	require.Equal(t, []string{"KVCTL_DEMO_REPLICA_READS=1"}, c.Services[Clusterstat].Environment)
	builds := 0
	for _, svc := range c.Services {
		if svc.Build != nil {
			builds++
		}
	}
	require.Equal(t, 3, builds)
	for _, n := range m.Nodes {
		svc := c.Services[NodeService(n.ID)]
		require.Empty(t, svc.Ports)
		require.Equal(t, []string{TokenEnv, "KVCTL_DEMO_ISOLATION_FILE=" + IsolationFile}, svc.Environment)
		require.Len(t, svc.Networks["cluster"].Aliases, 1)
		require.Contains(t, svc.Command, n.ID)
	}
	m.Nodes[0].Repl.ConnectAddr = "127.0.0.1:7001"
	_, err = Render(m, options)
	require.ErrorContains(t, err, "Docker DNS")
}

func TestLargeExampleRendersWithoutDocker(t *testing.T) {
	m, err := manifest.Load("../../manifest/testdata/64-shards.yaml")
	require.NoError(t, err)
	raw, err := Render(m, Options{})
	require.NoError(t, err)
	var c config
	require.NoError(t, yaml.Unmarshal(raw, &c))
	require.Len(t, c.Services, 23)
	replicas := 0
	for _, group := range m.Shards {
		replicas += len(group.Replicas)
	}
	require.Equal(t, 192, replicas)
}
