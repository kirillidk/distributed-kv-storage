package repl

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"syscall"
	"time"
)

const EngineGuardCommand = "engine-guard"

type engineProcess struct {
	pid    int
	wait   <-chan error
	signal func(os.Signal) error
}

func startEngine(ctx context.Context, cmd *exec.Cmd, lockPath string) (*engineProcess, error) {
	if lockPath == "" {
		if err := cmd.Start(); err != nil {
			return nil, err
		}
		wait := make(chan error, 1)
		go func() { wait <- cmd.Wait() }()
		return &engineProcess{pid: cmd.Process.Pid, wait: wait, signal: cmd.Process.Signal}, nil
	}
	if cmd.Err != nil {
		return nil, cmd.Err
	}
	lock, err := waitEngineLock(ctx, lockPath)
	if err != nil {
		return nil, err
	}
	defer lock.Close()

	controlRead, controlWrite, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	defer controlRead.Close()
	reportRead, reportWrite, err := os.Pipe()
	if err != nil {
		controlWrite.Close()
		return nil, err
	}
	defer reportRead.Close()
	defer reportWrite.Close()
	self, err := os.Executable()
	if err != nil {
		controlWrite.Close()
		return nil, err
	}
	guard := exec.Command(self, append([]string{EngineGuardCommand}, cmd.Args...)...)
	guard.Env, guard.Stdout, guard.Stderr = cmd.Env, cmd.Stdout, cmd.Stderr
	guard.ExtraFiles = []*os.File{lock, controlRead, reportWrite}
	guard.WaitDelay = cmd.WaitDelay
	if err := guard.Start(); err != nil {
		controlWrite.Close()
		return nil, err
	}
	reportWrite.Close()

	wait := make(chan error, 1)
	go func() {
		err := guard.Wait()
		controlWrite.Close()
		wait <- err
	}()
	type started struct {
		pid int
		err error
	}
	report := make(chan started, 1)
	go func() {
		var pid int
		_, err := fmt.Fscan(reportRead, &pid)
		report <- started{pid, err}
	}()
	select {
	case <-ctx.Done():
		controlWrite.Close()
		<-wait
		return nil, ctx.Err()
	case result := <-report:
		if result.err != nil || result.pid <= 0 {
			controlWrite.Close()
			return nil, fmt.Errorf("engine guard did not report the child PID: %w", errors.Join(result.err, <-wait))
		}
		return &engineProcess{pid: result.pid, wait: wait, signal: func(signal os.Signal) error {
			op := byte('t')
			if signal == os.Kill {
				op = 'k'
			}
			_, err := controlWrite.Write([]byte{op})
			return err
		}}, nil
	}
}

func waitEngineLock(ctx context.Context, path string) (*os.File, error) {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for ctx.Err() == nil {
		file, err := lockStateFile(path)
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			return file, err
		}
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
	return nil, ctx.Err()
}

// RunEngineGuard is used by repl's re-exec path. The control pipe closes when
// repl exits, including SIGKILL. The guard reaps the child before releasing
// the per-replica lock, so a new repl cannot overlap it with a second engine.
func RunEngineGuard(args []string) error {
	if len(args) == 0 {
		return errors.New("engine guard requires a command")
	}
	lock := os.NewFile(3, "engine lock")
	control := os.NewFile(4, "repl control")
	report := os.NewFile(5, "engine PID")
	defer lock.Close()
	defer control.Close()
	defer report.Close()
	if _, err := lock.Stat(); err != nil {
		return fmt.Errorf("engine guard requires inherited descriptors: %w", err)
	}
	if _, err := control.Stat(); err != nil {
		return err
	}
	if _, err := report.Stat(); err != nil {
		return err
	}
	syscall.CloseOnExec(4)
	syscall.CloseOnExec(5)
	cmd := exec.Command(args[0], args[1:]...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	cmd.ExtraFiles = []*os.File{lock}
	if err := cmd.Start(); err != nil {
		return err
	}
	go func() {
		defer cmd.Process.Kill()
		var op [1]byte
		for {
			if _, err := io.ReadFull(control, op[:]); err != nil {
				return
			}
			switch op[0] {
			case 't':
				_ = cmd.Process.Signal(syscall.SIGTERM)
			case 'k':
				return
			}
		}
	}()
	if _, err := fmt.Fprintln(report, cmd.Process.Pid); err != nil {
		_ = cmd.Process.Kill()
	}
	report.Close()
	return cmd.Wait()
}
