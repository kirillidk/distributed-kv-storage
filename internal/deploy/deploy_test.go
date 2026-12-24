package deploy

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"github.com/kirillidk/distributed-kv-storage/internal/deploy/docker"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"github.com/stretchr/testify/require"
)

func TestProjectPathsAndSerialization(t *testing.T) {
	t.Setenv("KVCTL_HOME", t.TempDir())
	store, err := NewStore()
	require.NoError(t, err)
	for _, id := range []string{"../escape", "/absolute", "a/b", "..", ""} {
		_, err := projectKey(id)
		require.Error(t, err)
	}
	upper, _ := projectKey("Demo")
	lower, _ := projectKey("demo")
	require.NotEqual(t, upper, lower)
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(store.root, 0700))
	require.NoError(t, os.Symlink(dir, filepath.Join(store.root, upper)))
	err = store.withProject(t.Context(), "Demo", true, func(*project) error {
		t.Fatal("opened a symlink as a project")
		return nil
	})
	require.ErrorContains(t, err, "symlink")
	require.NoError(t, store.withProject(t.Context(), "demo", true, func(*project) error {
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		err := store.withProject(ctx, "demo", true, func(*project) error {
			t.Fatal("project lock allowed a concurrent mutation")
			return nil
		})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		return nil
	}))
}

func TestProxyAddressRequiresRunningProject(t *testing.T) {
	t.Setenv("KVCTL_HOME", t.TempDir())
	store, err := NewStore()
	require.NoError(t, err)
	for _, phase := range []string{"starting", "running", "stopped"} {
		require.NoError(t, store.withProject(t.Context(), "demo", true, func(p *project) error {
			p.state = State{ClusterID: "demo", Owner: "11111111111111111111111111111111", ProxyPort: 9000, StatPort: 8080, Lifecycle: phase}
			return p.save()
		}))
		addr, err := store.ProxyAddress("demo")
		if phase == "running" {
			require.NoError(t, err)
			require.Equal(t, "127.0.0.1:9000", addr)
		} else {
			require.ErrorContains(t, err, phase)
			require.Empty(t, addr)
		}
	}
}

func TestNodeIsolationRequiresOwnedProjectAndKnownNode(t *testing.T) {
	t.Setenv("KVCTL_HOME", t.TempDir())
	store, err := NewStore()
	require.NoError(t, err)
	m, err := manifest.Load("../../examples/base.yaml")
	require.NoError(t, err)
	const owner = "11111111111111111111111111111111"
	require.NoError(t, store.withProject(t.Context(), m.ClusterID, true, func(p *project) error {
		p.docker.Owner = owner
		require.NoError(t, p.initialize(m, docker.Options{}.WithDefaults(), []byte("compose"), "test-token"))
		p.state.Lifecycle = "running"
		return p.save()
	}))
	var commands [][]string
	actualOwner := owner
	store.Runner = func(_ context.Context, args, _ []string, stdout, _ io.Writer) error {
		switch {
		case args[0] == "container" && args[1] == "ls":
			_, _ = io.WriteString(stdout, "container-id")
		case args[0] == "container" && args[1] == "inspect":
			_, _ = io.WriteString(stdout, `{"kvctl.owner":"`+actualOwner+`","com.docker.compose.project":"`+docker.ProjectName(m.ClusterID)+`"}`)
		case args[0] == "compose":
			commands = append(commands, args[9:])
		}
		return nil
	}
	node := m.Nodes[0].ID
	require.Error(t, store.NodeIsolation(t.Context(), m.ClusterID, "unknown", true))
	actualOwner = "foreign"
	require.ErrorContains(t, store.NodeIsolation(t.Context(), m.ClusterID, node, true), "belongs to another deployment")
	require.Empty(t, commands)
	actualOwner = owner
	require.NoError(t, store.NodeIsolation(t.Context(), m.ClusterID, node, true))
	require.NoError(t, store.NodeIsolation(t.Context(), m.ClusterID, node, false))
	service := docker.NodeService(node)
	require.Equal(t, [][]string{
		{"exec", "-T", service, "touch", docker.IsolationFile},
		{"exec", "-T", service, "rm", "-f", docker.IsolationFile},
	}, commands)
}

func TestPendingPromotionRequiresConfirmedRevision(t *testing.T) {
	t.Setenv("KVCTL_HOME", t.TempDir())
	store, err := NewStore()
	require.NoError(t, err)
	base, err := manifest.Load("../../examples/base.yaml")
	require.NoError(t, err)
	next, err := manifest.Load("../../examples/selected.yaml")
	require.NoError(t, err)
	require.NoError(t, store.withProject(t.Context(), base.ClusterID, true, func(p *project) error {
		p.docker.Owner = "11111111111111111111111111111111"
		require.NoError(t, p.initialize(base, docker.Options{}.WithDefaults(), []byte("compose"), "sample-token"))
		info, err := p.root.Stat(tokenFile)
		require.NoError(t, err)
		require.EqualValues(t, 0600, info.Mode().Perm())
		data, err := next.ExpandedYAML()
		require.NoError(t, err)
		require.NoError(t, p.write(pendingFile, data, 0644))
		p.state.PendingRevision = next.Revision()
		require.NoError(t, p.save())
		op := &replv1.ManifestOperation{Phase: running, Revision: next.Revision(), Generation: 1}
		result, err := p.reconcile(base, &replv1.GetManifestStatusResponse{CurrentRevision: base.Revision(), Operation: op})
		require.NoError(t, err)
		require.Equal(t, base.Revision(), result.Revision())
		_, err = p.reconcile(base, &replv1.GetManifestStatusResponse{CurrentRevision: "foreign"})
		require.ErrorContains(t, err, "unknown coordinator revision")
		op.Phase = completed
		result, err = p.reconcile(base, &replv1.GetManifestStatusResponse{CurrentRevision: next.Revision(), Operation: op})
		require.NoError(t, err)
		require.Equal(t, next.Revision(), result.Revision())
		current, err := p.manifest(currentFile)
		require.NoError(t, err)
		require.Equal(t, next.Revision(), current.Revision())
		_, err = p.root.Stat(pendingFile)
		require.True(t, os.IsNotExist(err))
		return nil
	}))
}

func TestCompletedColumnPromotesComposeAndCurrentTogether(t *testing.T) {
	t.Setenv("KVCTL_HOME", t.TempDir())
	store, err := NewStore()
	require.NoError(t, err)
	current, err := manifest.Load("../../examples/column.yaml")
	require.NoError(t, err)
	target, err := manifest.Load("../../examples/with-d.yaml")
	require.NoError(t, err)
	require.NoError(t, store.withProject(t.Context(), current.ClusterID, true, func(p *project) error {
		p.docker.Owner = "11111111111111111111111111111111"
		options := docker.Options{Context: t.TempDir()}.WithDefaults()
		baseCompose, err := docker.Render(current, options)
		require.NoError(t, err)
		require.NoError(t, p.initialize(current, options, baseCompose, "test-token"))
		data, err := target.ExpandedYAML()
		require.NoError(t, err)
		require.NoError(t, p.write(pendingFile, data, 0644))
		p.state.PendingRevision = target.Revision()
		require.NoError(t, p.save())
		old := &replv1.GetManifestStatusResponse{CurrentRevision: current.Revision(),
			Operation: &replv1.ManifestOperation{Revision: target.Revision(), Generation: 3, Phase: running}}
		m, err := p.reconcile(current, old)
		require.NoError(t, err)
		require.Equal(t, current.Revision(), m.Revision())
		compose, err := p.root.ReadFile("compose.yaml")
		require.NoError(t, err)
		require.Equal(t, baseCompose, compose)

		old.CurrentRevision, old.Operation.Phase = target.Revision(), completed
		m, err = p.reconcile(current, old)
		require.NoError(t, err)
		require.Equal(t, target.Revision(), m.Revision())
		compose, err = p.root.ReadFile("compose.yaml")
		require.NoError(t, err)
		expected, err := docker.Render(target, options)
		require.NoError(t, err)
		require.Equal(t, expected, compose)
		saved, err := p.load()
		require.NoError(t, err)
		require.Equal(t, target.Revision(), saved.CurrentRevision)
		require.Empty(t, saved.PendingRevision)
		return nil
	}))
}
