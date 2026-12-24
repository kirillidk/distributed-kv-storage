package deploy

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/kirillidk/distributed-kv-storage/internal/deploy/docker"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
)

func (p *project) composeFor(m *manifest.Manifest, options docker.Options) ([]byte, error) {
	contextDir := p.state.BuildContext
	if contextDir == "" {
		var err error
		contextDir, err = os.Getwd()
		if err != nil {
			return nil, err
		}
	}
	options.Context, options.ProxyPort, options.ClusterstatPort = contextDir, p.state.ProxyPort, p.state.StatPort
	return docker.Render(m, options)
}

func (p *project) startColumn(ctx context.Context, plan *manifest.ColumnAdditionPlan, compose, snapshot []byte, diag io.Writer) error {
	token, err := p.root.ReadFile(tokenFile)
	if err != nil {
		return err
	}
	serviceArgs := []string{"up", "-d", "--no-deps", "--no-recreate", "--no-build", "--pull", "never"}
	for _, node := range plan.Nodes {
		serviceArgs = append(serviceArgs, docker.NodeService(node.ID))
	}
	for _, path := range []string{learnerFile(plan.Desired), topologyFile} {
		if err := p.write(path, snapshot, 0644); err != nil {
			return err
		}
	}
	if err := p.write("compose.yaml", compose, 0600); err != nil {
		return err
	}
	return p.docker.Compose(ctx, strings.TrimSpace(string(token)), diag, diag, serviceArgs...)
}

// A stopped learner may be started again using the exact topology it joined.
func learnerFile(m *manifest.Manifest) string {
	return fmt.Sprintf("config/learner-%s.yaml", m.Revision())
}
