package deploy

import (
	"context"
	"io"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/kirillidk/distributed-kv-storage/internal/deploy/docker"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"github.com/stretchr/testify/require"
)

func TestDestroyStopsOnlyAttachedDemo(t *testing.T) {
	t.Setenv("KVCTL_HOME", t.TempDir())
	store, err := NewStore()
	require.NoError(t, err)
	store.Runner = func(context.Context, []string, []string, io.Writer, io.Writer) error { return nil }
	m, err := manifest.Load("../../examples/base.yaml")
	require.NoError(t, err)

	// Simulate an attached UI with a real PID and no listening port.
	var dir string
	require.NoError(t, store.withProject(t.Context(), m.ClusterID, true, func(p *project) error {
		dir = p.docker.Dir
		p.docker.Owner = "11111111111111111111111111111111"
		return p.initialize(m, docker.Options{}.WithDefaults(), []byte("compose"), "test-token")
	}))
	ui := exec.Command("sleep", "30")
	ui.Args[0] = filepath.Join(dir, "demo-emulator") + " --attach-manifest " + filepath.Join(dir, currentFile)
	require.NoError(t, ui.Start())
	done := make(chan struct{})
	go func() {
		_ = ui.Wait()
		close(done)
	}()
	t.Cleanup(func() {
		_ = ui.Process.Kill()
		<-done
	})

	require.NoError(t, store.withProject(t.Context(), m.ClusterID, false, func(p *project) error {
		require.NoError(t, p.write(demoPIDFile, []byte(strconv.Itoa(ui.Process.Pid)), 0600))
		pid, err := p.demoPID(t.Context())
		require.NoError(t, err)
		require.Equal(t, ui.Process.Pid, pid)
		// A stale PID pointing to another project's UI must be ignored.
		p.docker.Dir = filepath.Join(dir, "another-project")
		pid, err = p.demoPID(t.Context())
		require.NoError(t, err)
		require.Zero(t, pid)
		return nil
	}))
	require.NoError(t, store.Down(t.Context(), m.ClusterID, false, io.Discard, io.Discard))
	select {
	case <-done:
		t.Fatal("down stopped the UI")
	default:
	}
	require.NoError(t, store.Down(t.Context(), m.ClusterID, true, io.Discard, io.Discard))
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("destroy left the UI running")
	}
	require.NoDirExists(t, dir)
}
