// Package deploy manages the local lifecycle of Docker Compose deployments.
package deploy

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"syscall"
	"time"

	"github.com/kirillidk/distributed-kv-storage/internal/deploy/docker"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
)

const (
	currentFile  = "config/cluster.yaml"
	pendingFile  = "config/pending.yaml"
	topologyFile = "config/topology.yaml"
	tokenFile    = "secrets/manifest-token"
)

type State struct {
	ClusterID       string `json:"cluster_id"`
	Owner           string `json:"owner"`
	ProxyPort       int    `json:"proxy_port"`
	StatPort        int    `json:"clusterstat_port"`
	CurrentRevision string `json:"current_revision"`
	PendingRevision string `json:"pending_revision,omitempty"`
	Lifecycle       string `json:"lifecycle"`
	BuildContext    string `json:"build_context,omitempty"`
}

func (s State) ProxyAddress() string { return fmt.Sprintf("127.0.0.1:%d", s.ProxyPort) }
func (s State) StatURL() string      { return fmt.Sprintf("http://127.0.0.1:%d", s.StatPort) }

type Store struct {
	root   string
	Runner docker.Runner
}

func NewStore() (*Store, error) {
	home := os.Getenv("KVCTL_HOME")
	if home == "" {
		var err error
		home, err = os.UserHomeDir()
		if err != nil {
			return nil, err
		}
		home = filepath.Join(home, ".kvctl")
	}
	root, err := filepath.Abs(filepath.Join(home, "clusters"))
	if err != nil {
		return nil, err
	}
	return &Store{root: root, Runner: docker.Exec}, nil
}

var safeID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,62}$`)

func projectKey(id string) (string, error) {
	if !safeID.MatchString(id) {
		return "", fmt.Errorf("invalid cluster ID %q (use 1–63 letters, digits, dots, underscores or hyphens)", id)
	}
	return docker.ProjectName(id), nil
}

type project struct {
	root   *os.Root
	docker docker.Project
	state  State
	remove func() error
}

func plainDirectory(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("%s must be a real directory", path)
	}
	return nil
}

func (s *Store) openRoot(create bool) (*os.Root, error) {
	parent := filepath.Dir(s.root)
	if create {
		if err := os.MkdirAll(parent, 0700); err != nil {
			return nil, err
		}
	}
	if err := plainDirectory(parent); err != nil {
		return nil, err
	}
	if create {
		if err := os.Mkdir(s.root, 0700); err != nil && !errors.Is(err, fs.ErrExist) {
			return nil, err
		}
	}
	if err := plainDirectory(s.root); err != nil {
		return nil, err
	}
	return os.OpenRoot(s.root)
}

// Lock files live beside project directories and survive destroy so concurrent
// invocations cannot take locks on different inodes for the same cluster.
func lock(ctx context.Context, root *os.Root, name string) (*os.File, error) {
	f, err := root.OpenFile("."+name+".lock", os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	for {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return f, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			f.Close()
			return nil, err
		}
		select {
		case <-ctx.Done():
			f.Close()
			return nil, ctx.Err()
		case <-time.After(70 * time.Millisecond):
		}
	}
}

func (s *Store) withProject(ctx context.Context, id string, create bool, fn func(*project) error) error {
	name, err := projectKey(id)
	if err != nil {
		return err
	}
	root, err := s.openRoot(create)
	if err != nil {
		return err
	}
	defer root.Close()
	f, err := lock(ctx, root, name)
	if err != nil {
		return err
	}
	defer f.Close()
	if create {
		if err := root.Mkdir(name, 0700); err != nil && !errors.Is(err, fs.ErrExist) {
			return err
		}
	}
	info, err := root.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("cluster %q is not registered: %w", id, err)
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("project directory %q must not be a symlink", name)
	}
	dir, err := root.OpenRoot(name)
	if err != nil {
		return err
	}
	defer dir.Close()
	p := &project{root: dir, docker: docker.Project{Name: name, Dir: filepath.Join(s.root, name), Run: s.Runner}, remove: func() error { return root.RemoveAll(name) }}
	p.state, err = p.load()
	if err != nil && (!create || !errors.Is(err, fs.ErrNotExist)) {
		return err
	}
	if p.state.ClusterID != "" && p.state.ClusterID != id {
		return fmt.Errorf("state belongs to a different cluster")
	}
	p.docker.Owner = p.state.Owner
	return fn(p)
}

func (p *project) load() (State, error) {
	var st State
	data, err := p.root.ReadFile("state.json")
	if err != nil {
		return st, err
	}
	if err := json.Unmarshal(data, &st); err != nil {
		return st, err
	}
	key, err := projectKey(st.ClusterID)
	owner, decodeErr := hex.DecodeString(st.Owner)
	if err != nil || key != p.docker.Name || decodeErr != nil || len(owner) != 16 ||
		st.ProxyPort < 1 || st.ProxyPort > 65535 || st.StatPort < 1 || st.StatPort > 65535 || st.ProxyPort == st.StatPort {
		return State{}, fmt.Errorf("invalid deployment state")
	}
	return st, nil
}

func (p *project) save() error {
	data, err := json.MarshalIndent(p.state, "", "  ")
	if err != nil {
		return err
	}
	return p.write("state.json", append(data, '\n'), 0600)
}

func (p *project) write(name string, data []byte, mode fs.FileMode) error {
	tmp := name + "." + rand.Text() + ".tmp"
	f, err := p.root.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	defer p.root.Remove(tmp)
	_, err = f.Write(data)
	if err == nil {
		err = f.Chmod(mode)
	}
	if err == nil {
		err = f.Sync()
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	return p.root.Rename(tmp, name)
}

func (p *project) manifest(name string) (*manifest.Manifest, error) {
	f, err := p.root.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return manifest.Decode(f)
}

// Docker uses these host paths directly, so require real directories and
// regular files even though the local file operations are already root-bound.
func (p *project) checkFiles() error {
	for _, name := range []string{"config", "secrets", "compose.yaml", currentFile, tokenFile, pendingFile, topologyFile} {
		info, err := p.root.Lstat(name)
		if (name == pendingFile || name == topologyFile) && errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if name == "config" || name == "secrets" {
			if info.IsDir() {
				continue
			}
		} else if info.Mode().IsRegular() {
			if name != tokenFile || info.Mode().Perm() == 0600 {
				continue
			}
		}
		return fmt.Errorf("invalid project path or permissions: %s", name)
	}
	return nil
}

func (s *Store) ProxyAddress(id string) (string, error) {
	name, err := projectKey(id)
	if err != nil {
		return "", err
	}
	root, err := s.openRoot(false)
	if err != nil {
		return "", err
	}
	defer root.Close()
	info, err := root.Lstat(name)
	if err != nil {
		return "", fmt.Errorf("cluster %q: %w", id, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("project directory %q must not be a symlink", name)
	}
	dir, err := root.OpenRoot(name)
	if err != nil {
		return "", err
	}
	defer dir.Close()
	p := project{root: dir, docker: docker.Project{Name: name}}
	st, err := p.load()
	if err != nil {
		return "", err
	}
	if st.ClusterID != id {
		return "", fmt.Errorf("state belongs to a different cluster")
	}
	// Once down releases a port, another deployment can reuse it.
	if st.Lifecycle != "running" {
		return "", fmt.Errorf("cluster %q is %s, start it with kvctl up -f %s", id, st.Lifecycle, filepath.Join(s.root, name, currentFile))
	}
	return st.ProxyAddress(), nil
}
