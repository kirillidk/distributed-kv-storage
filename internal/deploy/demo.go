package deploy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	defaultDemoPort = 8090
	demoPIDFile     = "demo.pid"
)

// Hold the project lock until the UI has published its PID so destroy
// cannot remove its manifest during startup.
func (s *Store) StartDemo(ctx context.Context, id string, diag io.Writer) (string, error) {
	var port int
	err := s.withProject(ctx, id, false, func(p *project) error {
		if p.state.Lifecycle != "running" {
			return fmt.Errorf("cluster %q is %s", id, p.state.Lifecycle)
		}
		if err := p.checkFiles(); err != nil {
			return err
		}
		if _, err := p.get(ctx, "/healthz"); err != nil {
			return fmt.Errorf("cluster %q is unavailable: %w", id, err)
		}
		pid, savedPort, err := p.demoProcess(ctx)
		if err != nil {
			return err
		}
		if pid != 0 {
			port = savedPort
			return nil
		}
		port, err = demoPort()
		if err != nil {
			return err
		}
		return p.launchDemo(ctx, port, diag)
	})
	if err != nil {
		return "", err
	}
	return demoURL(port) + "/#replicas", nil
}

func demoURL(port int) string {
	return fmt.Sprintf("http://127.0.0.1:%d", port)
}

// Another project may already be using the default dashboard port.
func demoPort() (int, error) {
	listener, err := net.Listen("tcp4", fmt.Sprintf("127.0.0.1:%d", defaultDemoPort))
	if errors.Is(err, syscall.EADDRINUSE) {
		listener, err = net.Listen("tcp4", "127.0.0.1:0")
	}
	if err != nil {
		return 0, fmt.Errorf("choose UI port: %w", err)
	}
	defer listener.Close()
	return listener.Addr().(*net.TCPAddr).Port, nil
}

func (s *Store) StopDemo(ctx context.Context, id string) error {
	return s.withProject(ctx, id, false, func(p *project) error {
		return p.stopDemo(ctx)
	})
}

func (p *project) demoProcess(ctx context.Context) (int, int, error) {
	raw, err := p.root.ReadFile(demoPIDFile)
	if errors.Is(err, os.ErrNotExist) {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, err
	}
	// Older deployments saved only a PID and always used port 8090.
	pidText, portText, hasPort := strings.Cut(strings.TrimSpace(string(raw)), " ")
	pid, err := strconv.Atoi(pidText)
	if err != nil || pid <= 0 {
		return 0, 0, nil
	}
	port := defaultDemoPort
	if hasPort {
		port, err = strconv.Atoi(portText)
		if err != nil || port < 1 || port > 65535 {
			return 0, 0, nil
		}
	}
	// A stale PID can belong to another process, including another project's UI.
	command, err := exec.CommandContext(ctx, "ps", "-ww", "-p", strconv.Itoa(pid), "-o", "command=").Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) && exit.ExitCode() == 1 && len(exit.Stderr) == 0 {
			return 0, 0, nil
		}
		return 0, 0, fmt.Errorf("check demo process %d: %w", pid, err)
	}
	prefix := filepath.Join(p.docker.Dir, "demo-emulator") + " --attach-manifest " + filepath.Join(p.docker.Dir, currentFile) + " "
	if !strings.HasPrefix(string(command), prefix) {
		return 0, 0, nil
	}
	return pid, port, nil
}

func (p *project) stopDemo(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	pid, _, err := p.demoProcess(ctx)
	if err != nil {
		return err
	}
	if pid != 0 {
		if err := syscall.Kill(pid, syscall.SIGTERM); err != nil && !errors.Is(err, syscall.ESRCH) {
			return err
		}
		for {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(70 * time.Millisecond):
			}
			current, _, err := p.demoProcess(ctx)
			if err != nil {
				return err
			}
			if current != pid {
				break
			}
		}
	}
	if err := p.root.Remove(demoPIDFile); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func (p *project) launchDemo(ctx context.Context, port int, diag io.Writer) error {
	dir := p.docker.Dir
	path := filepath.Join(dir, currentFile)
	proxy := p.state.ProxyAddress()
	stat := strings.TrimPrefix(p.state.StatURL(), "http://")
	executable := filepath.Join(dir, "demo-emulator")
	build := exec.CommandContext(ctx, "go", "build", "-o", executable, "./cmd/emulator")
	build.Stdout, build.Stderr = diag, diag
	if err := build.Run(); err != nil {
		return fmt.Errorf("build emulator: %w", err)
	}
	logPath := filepath.Join(dir, "demo.log")
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return err
	}
	defer logFile.Close()
	cmd := exec.Command(executable, "--attach-manifest", path, "--attach-proxy-address", proxy, "--clusterstat-address", stat, "--port", strconv.Itoa(port))
	cmd.Stdout, cmd.Stderr = logFile, logFile
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	client := &http.Client{Timeout: 400 * time.Millisecond, Transport: &http.Transport{}}
	defer client.CloseIdleConnections()
	wait, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for {
		select {
		case err := <-done:
			return fmt.Errorf("demo UI exited: %v (see %s)", err, logPath)
		case <-wait.Done():
			_ = cmd.Process.Signal(syscall.SIGTERM)
			return fmt.Errorf("demo UI startup: %w (see %s)", wait.Err(), logPath)
		case <-time.After(100 * time.Millisecond):
		}
		req, err := http.NewRequestWithContext(wait, http.MethodGet, demoURL(port)+"/api/state", nil)
		if err != nil {
			continue
		}
		resp, err := client.Do(req)
		if err != nil {
			continue
		}
		var state struct {
			PID int    `json:"controller_pid"`
			ID  string `json:"project_id"`
		}
		err = json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&state)
		resp.Body.Close()
		if err == nil && state.PID == cmd.Process.Pid && state.ID == p.state.ClusterID {
			if err := p.write(demoPIDFile, []byte(fmt.Sprintf("%d %d", state.PID, port)), 0600); err != nil {
				_ = cmd.Process.Signal(syscall.SIGTERM)
				return err
			}
			return nil
		}
	}
}
