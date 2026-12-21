package docker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// Runner receives argv directly. Environment overrides are passed separately.
type Runner func(ctx context.Context, args, env []string, stdout, stderr io.Writer) error

func Exec(ctx context.Context, args, env []string, stdout, stderr io.Writer) error {
	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.Env = append(os.Environ(), env...)
	cmd.Stdout, cmd.Stderr = stdout, stderr
	return cmd.Run()
}

type Project struct {
	Name, Dir, Owner string
	Run              Runner
}

func (p Project) composeArgs(args ...string) []string {
	return append([]string{"compose", "--env-file", "/dev/null", "--project-name", p.Name, "--project-directory", p.Dir, "-f", filepath.Join(p.Dir, "compose.yaml")}, args...)
}

func (p Project) Compose(ctx context.Context, token string, stdout, stderr io.Writer, args ...string) error {
	if err := p.Run(ctx, p.composeArgs(args...), []string{OwnerEnv + "=" + p.Owner, TokenEnv + "=" + token}, stdout, stderr); err != nil {
		return fmt.Errorf("docker compose %s: %w", args[0], err)
	}
	return nil
}

func (p Project) query(ctx context.Context, args ...string) (string, error) {
	var stdout, stderr bytes.Buffer
	err := p.Run(ctx, args, []string{OwnerEnv + "=" + p.Owner, TokenEnv + "="}, &stdout, &stderr)
	if err != nil {
		return "", fmt.Errorf("docker %s: %w: %s", args[0], err, strings.TrimSpace(stderr.String()))
	}
	return stdout.String(), nil
}

func (p Project) Check(ctx context.Context) error {
	if _, err := p.query(ctx, "compose", "version"); err != nil {
		return err
	}
	_, err := p.query(ctx, "info", "--format", "{{.ServerVersion}}")
	return err
}

type Container struct {
	Service string
	State   string
}

func (p Project) Containers(ctx context.Context) (map[string]string, error) {
	data, err := p.query(ctx, p.composeArgs("ps", "--all", "--format", "json")...)
	if err != nil {
		return nil, err
	}
	var containers []Container
	data = strings.TrimSpace(data)
	if strings.HasPrefix(data, "[") {
		err = json.Unmarshal([]byte(data), &containers)
	} else {
		decoder := json.NewDecoder(strings.NewReader(data))
		for decoder.More() {
			var c Container
			if err = decoder.Decode(&c); err != nil {
				break
			}
			containers = append(containers, c)
		}
	}
	if err != nil {
		return nil, fmt.Errorf("decode compose ps: %w", err)
	}
	result := make(map[string]string, len(containers))
	for _, c := range containers {
		result[c.Service] = c.State
	}
	return result, nil
}

// Owned verifies project labels before an operation can start or remove
// resources. It also catches same-name volumes and networks without labels.
func (p Project) Owned(ctx context.Context) ([]string, error) {
	var volumes []string
	for _, kind := range []string{"container", "network", "volume"} {
		args := []string{kind, "ls", "-q", "--filter", "label=com.docker.compose.project=" + p.Name}
		if kind == "container" {
			args = append(args, "--all")
		}
		result, err := p.query(ctx, args...)
		if err != nil {
			return nil, err
		}
		names := strings.Fields(result)
		if kind != "container" {
			result, err = p.query(ctx, kind, "ls", "--format", "{{.Name}}")
			if err != nil {
				return nil, err
			}
			for _, name := range strings.Fields(result) {
				if strings.HasPrefix(name, p.Name+"_") {
					names = append(names, name)
				}
			}
		}
		verified := make(map[string]bool)
		for _, name := range names {
			if verified[name] {
				continue
			}
			verified[name] = true
			template := "{{json .Labels}}"
			if kind == "container" {
				template = "{{json .Config.Labels}}"
			}
			labelsJSON, err := p.query(ctx, kind, "inspect", "--format", template, name)
			if err != nil {
				return nil, err
			}
			var labels map[string]string
			if err := json.Unmarshal([]byte(labelsJSON), &labels); err != nil {
				return nil, fmt.Errorf("decode %s %q labels: %w", kind, name, err)
			}
			if labels[OwnerLabel] != p.Owner || labels["com.docker.compose.project"] != p.Name {
				return nil, fmt.Errorf("%s %q belongs to another deployment", kind, name)
			}
			if kind == "volume" {
				volumes = append(volumes, name)
			}
		}
	}
	return volumes, nil
}

func (p Project) RemoveVolumes(ctx context.Context, volumes []string, stderr io.Writer) error {
	if len(volumes) == 0 {
		return nil
	}
	return p.Run(ctx, append([]string{"volume", "rm"}, volumes...), nil, io.Discard, stderr)
}

func (p Project) OwnedImages(ctx context.Context) ([]string, error) {
	tags, err := p.query(ctx, "image", "ls", "--format", "{{.Repository}}:{{.Tag}}")
	if err != nil {
		return nil, err
	}
	local := make(map[string]bool)
	for _, name := range strings.Fields(tags) {
		local[name] = true
	}
	var owned []string
	for _, name := range Images(p.Name) {
		if !local[name] {
			continue
		}
		labels, err := p.query(ctx, "image", "inspect", "--format", "{{json .Config.Labels}}", name)
		if err != nil {
			return nil, err
		}
		var values map[string]string
		if err := json.Unmarshal([]byte(labels), &values); err != nil {
			return nil, err
		}
		if values[OwnerLabel] != p.Owner {
			return nil, fmt.Errorf("image %q belongs to another deployment", name)
		}
		owned = append(owned, name)
	}
	return owned, nil
}

func (p Project) RemoveImages(ctx context.Context, images []string, stderr io.Writer) error {
	if len(images) == 0 {
		return nil
	}
	return p.Run(ctx, append([]string{"image", "rm"}, images...), nil, io.Discard, stderr)
}
