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

func TestDownAndDestroyStopOnlyAttachedDemo(t *testing.T) {
	t.Run("down", func(t *testing.T) { testStopDemo(t, false) })
	t.Run("destroy", func(t *testing.T) { testStopDemo(t, true) })
}

func testStopDemo(t *testing.T, destroy bool) {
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
		record := strconv.Itoa(ui.Process.Pid)
		wantPort := defaultDemoPort
		if !destroy {
			record += " 28090"
			wantPort = 28090
		}
		require.NoError(t, p.write(demoPIDFile, []byte(record), 0600))
		pid, port, err := p.demoProcess(t.Context())
		require.Equal(t, wantPort, port)
		require.NoError(t, err)
		require.Equal(t, ui.Process.Pid, pid)
		// A stale PID pointing to another project's UI must be ignored.
		p.docker.Dir = filepath.Join(dir, "another-project")
		pid, _, err = p.demoProcess(t.Context())
		require.NoError(t, err)
		require.Zero(t, pid)
		return nil
	}))
	require.NoError(t, store.Down(t.Context(), m.ClusterID, destroy, io.Discard, io.Discard))
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("UI still running after shutdown")
	}
	if destroy {
		require.NoDirExists(t, dir)
	} else {
		require.FileExists(t, filepath.Join(dir, currentFile))
		require.NoFileExists(t, filepath.Join(dir, demoPIDFile))
	}
}
