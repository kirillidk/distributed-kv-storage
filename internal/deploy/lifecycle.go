package deploy

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"strings"

	"github.com/kirillidk/distributed-kv-storage/internal/deploy/docker"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
)

func (s *Store) Up(ctx context.Context, wanted *manifest.Manifest, options docker.Options, out, diag io.Writer) error {
	return s.withProject(ctx, wanted.ClusterID, true, func(p *project) error {
		if err := p.docker.Check(ctx); err != nil {
			return err
		}
		current := wanted
		token := ""
		if p.state.ClusterID == "" {
			options = options.WithDefaults()
			compose, err := docker.Render(wanted, options)
			if err != nil {
				return err
			}
			secret := make([]byte, 32)
			if _, err := rand.Read(secret); err != nil {
				return err
			}
			token = hex.EncodeToString(secret)
			owner := make([]byte, 16)
			if _, err := rand.Read(owner); err != nil {
				return err
			}
			p.docker.Owner = hex.EncodeToString(owner)
			if _, err := p.docker.Owned(ctx); err != nil {
				return err
			}
			if _, err := p.docker.OwnedImages(ctx); err != nil {
				return err
			}
			if err := checkPorts(nil, options.ProxyPort, options.ClusterstatPort); err != nil {
				return err
			}
			if err := p.initialize(wanted, options, compose, token); err != nil {
				return err
			}
		} else {
			if options.ProxyPort != 0 && options.ProxyPort != p.state.ProxyPort ||
				options.ClusterstatPort != 0 && options.ClusterstatPort != p.state.StatPort {
				return errors.New("published ports differ from the saved deployment")
			}
			if err := p.checkFiles(); err != nil {
				return err
			}
			if _, err := p.docker.Owned(ctx); err != nil {
				return err
			}
			var err error
			current, err = p.manifest(currentFile)
			if err != nil {
				return err
			}
			if wanted.Revision() != current.Revision() {
				return fmt.Errorf("manifest differs from deployed snapshot, use kvctl apply or start with -f %s/config/cluster.yaml", p.docker.Dir)
			}
			containers, err := p.docker.Containers(ctx)
			if err != nil {
				return err
			}
			if err := checkPorts(containers, p.state.ProxyPort, p.state.StatPort); err != nil {
				return err
			}
			data, err := p.root.ReadFile(tokenFile)
			if err != nil {
				return err
			}
			token = strings.TrimSpace(string(data))
			if token == "" {
				return errors.New("project manifest token is empty")
			}
		}

		p.state.Lifecycle = "starting"
		if err := p.save(); err != nil {
			return err
		}
		images, err := p.docker.OwnedImages(ctx)
		if err != nil {
			return err
		}
		if len(images) != len(docker.Images(p.docker.Name)) {
			if err := p.docker.Compose(ctx, "", diag, diag, "build"); err != nil {
				return err
			}
		}
		if err := p.docker.Compose(ctx, token, diag, diag, "up", "-d", "--no-recreate", "--no-build", "--pull", "never"); err != nil {
			return err
		}
		report, err := p.waitReady(ctx, current)
		if err != nil {
			return err
		}
		p.state.Lifecycle = "running"
		if err := p.save(); err != nil {
			return err
		}
		fmt.Fprintf(out, "cluster=%s nodes=%d shards=%d ready=%d/%d shards_with_leader=%d proxy=%s clusterstat=%s\n",
			p.state.ClusterID, len(current.Nodes), len(current.Shards), report.Ready, report.Engines, len(report.Leaders), p.state.ProxyAddress(), p.state.StatURL())
		fmt.Fprintf(out, "kvctl -i --cluster %s\n", p.state.ClusterID)
		return nil
	})
}

func (p *project) initialize(m *manifest.Manifest, o docker.Options, compose []byte, token string) error {
	for _, dir := range []struct {
		name string
		mode fs.FileMode
	}{
		{"config", 0755}, {"secrets", 0700},
	} {
		if err := p.root.Mkdir(dir.name, dir.mode); err != nil && !errors.Is(err, fs.ErrExist) {
			return err
		}
		info, err := p.root.Lstat(dir.name)
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return fmt.Errorf("%s must be a real directory", dir.name)
		}
		f, err := p.root.Open(dir.name)
		if err != nil {
			return err
		}
		if err := errors.Join(f.Chmod(dir.mode), f.Close()); err != nil {
			return err
		}
	}
	data, err := m.ExpandedYAML()
	if err != nil {
		return err
	}
	if err := p.write(currentFile, data, 0644); err != nil {
		return err
	}
	if err := p.write("compose.yaml", compose, 0600); err != nil {
		return err
	}
	if err := p.write(tokenFile, []byte(token+"\n"), 0600); err != nil {
		return err
	}
	p.state = State{ClusterID: m.ClusterID, Owner: p.docker.Owner, CurrentRevision: m.Revision(), ProxyPort: o.ProxyPort, StatPort: o.ClusterstatPort, Lifecycle: "starting", BuildContext: o.Context}
	return p.save()
}

func checkPorts(containers map[string]string, proxy, stat int) error {
	for _, binding := range []struct {
		name string
		port int
	}{{docker.Proxy, proxy}, {docker.Clusterstat, stat}} {
		if containers[binding.name] == "running" {
			continue
		}
		addr := fmt.Sprintf("127.0.0.1:%d", binding.port)
		listener, err := net.Listen("tcp4", addr)
		if err != nil {
			return fmt.Errorf("%s host port %s is unavailable: %w", binding.name, addr, err)
		}
		listener.Close()
	}
	return nil
}

func (s *Store) List(ctx context.Context, out io.Writer) error {
	root, err := s.openRoot(false)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer root.Close()
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !entry.IsDir() || !strings.HasPrefix(entry.Name(), "kvctl-") {
			continue
		}
		dir, err := root.OpenRoot(entry.Name())
		if err != nil {
			return err
		}
		p := project{root: dir, docker: docker.Project{Name: entry.Name()}}
		st, err := p.load()
		dir.Close()
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return fmt.Errorf("%s: %w", entry.Name(), err)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		fmt.Fprintf(out, "%s\t%s\t%s\t%s\n", st.ClusterID, st.Lifecycle, st.ProxyAddress(), st.StatURL())
	}
	return nil
}

func (s *Store) Logs(ctx context.Context, id, node string, follow bool, out, diag io.Writer) error {
	var deployment docker.Project
	args := []string{"logs", "--no-color"}
	if follow {
		args = append(args, "--follow")
	}
	err := s.withProject(ctx, id, false, func(p *project) error {
		if err := p.checkFiles(); err != nil {
			return err
		}
		if node != "" {
			m, err := p.manifest(currentFile)
			if err != nil {
				return err
			}
			if _, err = m.FindNode(node); err != nil {
				return err
			}
			args = append(args, docker.NodeService(node))
		}
		if _, err := p.docker.Owned(ctx); err != nil {
			return err
		}
		deployment = p.docker
		return nil
	})
	if err != nil {
		return err
	}
	return deployment.Compose(ctx, "", out, diag, args...)
}

func (s *Store) Down(ctx context.Context, id string, destroy bool, out, diag io.Writer) error {
	return s.withProject(ctx, id, false, func(p *project) error {
		if err := p.checkFiles(); err != nil {
			return err
		}
		volumes, err := p.docker.Owned(ctx)
		if err != nil {
			return err
		}
		var images []string
		if destroy {
			images, err = p.docker.OwnedImages(ctx)
			if err != nil {
				return err
			}
		}
		if err := p.stopDemo(ctx); err != nil {
			return fmt.Errorf("stop demo for %q: %w", id, err)
		}
		if err = p.docker.Compose(ctx, "", diag, diag, "down"); err != nil {
			return err
		}
		p.state.Lifecycle = "stopped"
		if !destroy {
			if err := p.save(); err != nil {
				return err
			}
			fmt.Fprintf(out, "cluster=%s stopped\n", id)
			return nil
		}
		if err = p.docker.RemoveVolumes(ctx, volumes, diag); err != nil {
			return err
		}
		if err = p.docker.RemoveImages(ctx, images, diag); err != nil {
			return err
		}
		if err := p.remove(); err != nil {
			return err
		}
		fmt.Fprintf(out, "cluster=%s destroyed\n", id)
		return nil
	})
}

// NodePower only addresses a service present in this deployment's manifests.
func (s *Store) NodePower(ctx context.Context, id, nodeID string, start bool) error {
	action := "stop"
	if start {
		action = "start"
	}
	return s.withOwnedNode(ctx, id, nodeID, func(p docker.Project, service string) error {
		return p.Compose(ctx, "", io.Discard, io.Discard, action, service)
	})
}

// NodeIsolation changes a fixed marker on the node's writable container layer.
func (s *Store) NodeIsolation(ctx context.Context, id, nodeID string, isolated bool) error {
	command := []string{"rm", "-f"}
	if isolated {
		command = []string{"touch"}
	}
	return s.withOwnedNode(ctx, id, nodeID, func(p docker.Project, service string) error {
		args := append([]string{"exec", "-T", service}, command...)
		return p.Compose(ctx, "", io.Discard, io.Discard, append(args, docker.IsolationFile)...)
	})
}

func (s *Store) withOwnedNode(ctx context.Context, id, nodeID string, run func(docker.Project, string) error) error {
	return s.withProject(ctx, id, false, func(p *project) error {
		if p.state.Lifecycle != "running" {
			return fmt.Errorf("cluster %q is %s", id, p.state.Lifecycle)
		}
		if err := p.checkFiles(); err != nil {
			return err
		}
		m, err := p.manifest(currentFile)
		if err != nil {
			return err
		}
		if _, err := m.FindNode(nodeID); err != nil {
			return err
		}
		if _, err := p.docker.Owned(ctx); err != nil {
			return err
		}
		return run(p.docker, docker.NodeService(nodeID))
	})
}
