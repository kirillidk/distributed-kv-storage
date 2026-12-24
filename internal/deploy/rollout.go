package deploy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path/filepath"
	"time"

	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"github.com/kirillidk/distributed-kv-storage/internal/deploy/docker"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
)

// Reconcile uses the coordinator as the authority before promoting a pending
// snapshot. Retaining pending.yaml through save also makes promotion retryable.
func (p *project) reconcile(current *manifest.Manifest, remote *replv1.GetManifestStatusResponse) (*manifest.Manifest, error) {
	pending, err := p.manifest(pendingFile)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	actual := remote.GetCurrentRevision()
	op := remote.GetOperation()
	if pending != nil && actual == pending.Revision() && op.GetPhase() == completed && op.GetRevision() == actual {
		if _, err := manifest.Plan(current, pending); err != nil {
			if _, columnErr := manifest.ColumnAddition(current, pending); columnErr != nil {
				return nil, err
			}
			compose, err := p.composeFor(pending, docker.Options{})
			if err != nil {
				return nil, err
			}
			if err := p.write("compose.yaml", compose, 0600); err != nil {
				return nil, err
			}
		}
		data, err := pending.ExpandedYAML()
		if err != nil {
			return nil, err
		}
		if err = p.write(currentFile, data, 0644); err != nil {
			return nil, err
		}
		p.state.CurrentRevision, p.state.PendingRevision = actual, ""
		if err = p.save(); err != nil {
			return nil, err
		}
		if err = p.root.Remove(pendingFile); err != nil {
			return nil, err
		}
		return pending, nil
	}
	if actual != current.Revision() {
		return nil, fmt.Errorf("unknown coordinator revision %q; saved snapshot is %s", actual, current.Revision())
	}
	if (op.GetPhase() == running || op.GetPhase() == failed) && (pending == nil || pending.Revision() != op.GetRevision()) {
		return nil, fmt.Errorf("coordinator has an unknown rollout target %s (generation %d)", op.GetRevision(), op.GetGeneration())
	}
	return current, nil
}

func (s *Store) Apply(ctx context.Context, wanted *manifest.Manifest, timeout time.Duration, in io.Reader, out, diag io.Writer) error {
	return s.withProject(ctx, wanted.ClusterID, false, func(p *project) error {
		if err := p.checkFiles(); err != nil {
			return err
		}
		current, err := p.manifest(currentFile)
		if err != nil {
			return err
		}
		if _, err = p.docker.Owned(ctx); err != nil {
			return err
		}
		containers, err := p.docker.Containers(ctx)
		if err != nil {
			return err
		}
		if containers[docker.NodeService(current.Coordinator())] != "running" {
			return errors.New("coordinator container is stopped; start the saved manifest first")
		}
		remote, err := p.manifestStatus(ctx, current, "")
		if err != nil {
			return err
		}
		current, err = p.reconcile(current, remote)
		if err != nil {
			return err
		}
		if p.state.PendingRevision != "" && p.state.PendingRevision != wanted.Revision() {
			pending, err := p.manifest(pendingFile)
			if err != nil {
				return err
			}
			if pending.TopologyRevision() != current.TopologyRevision() {
				return fmt.Errorf("retry the staged column target %s before applying another revision", p.state.PendingRevision)
			}
		}
		changes, planErr := manifest.Plan(current, wanted)
		var learnerCompose []byte
		var column *manifest.ColumnAdditionPlan
		if planErr != nil {
			column, planErr = manifest.ColumnAddition(current, wanted)
			if planErr != nil {
				return planErr
			}
			options := docker.Options{Learners: make(map[string]bool), LearnerManifest: "/etc/kv/" + filepath.Base(learnerFile(wanted))}
			for _, node := range column.Nodes {
				options.Learners[node.ID] = true
			}
			learnerCompose, err = p.composeFor(wanted, options)
			if err != nil {
				return err
			}
		}
		op := remote.GetOperation()
		if (op.GetPhase() == running || op.GetPhase() == failed) && wanted.Revision() != op.GetRevision() {
			return fmt.Errorf("retry the accepted target %s before applying another revision", op.GetRevision())
		}
		if len(changes) == 0 && column == nil {
			_, err = fmt.Fprintln(out, "Already up to date. No changes.")
			return err
		}
		approval := manifest.Approval(current.Revision(), op.GetGeneration(), wanted.Revision())
		if op.GetPhase() != running {
			diff := manifest.FormatPlan(changes)
			if column != nil {
				diff = manifest.FormatColumnAddition(column)
			}
			ok, err := manifest.Confirm(ctx, in, out, diff)
			if err != nil || !ok {
				return err
			}
		}
		data, err := wanted.ExpandedYAML()
		if err != nil {
			return err
		}
		if err := p.write(pendingFile, data, 0644); err != nil {
			return err
		}
		p.state.PendingRevision = wanted.Revision()
		if err := p.save(); err != nil {
			return err
		}
		if column != nil {
			if err := p.startColumn(ctx, column, learnerCompose, data, diag); err != nil {
				return err
			}
		}
		// The coordinator is reachable only within the Compose network.
		// Recheck the exact approved transition there without prompting twice.
		args := []string{"exec", "-T", "-e", docker.ApprovalEnv + "=" + approval,
			docker.NodeService(current.Coordinator()), "kvctl", "_apply",
			"--timeout", timeout.String(), "-f", docker.Pending}
		wait, cancel := context.WithTimeout(ctx, timeout)
		applyErr := p.docker.Compose(wait, "", out, diag, args...)
		cancel()
		remote, statusErr := p.manifestStatus(ctx, current, "")
		if statusErr != nil {
			return errors.Join(applyErr, fmt.Errorf("target remains pending: %w", statusErr))
		}
		applied, reconcileErr := p.reconcile(current, remote)
		if reconcileErr != nil {
			return errors.Join(applyErr, reconcileErr)
		}
		if applied.Revision() != wanted.Revision() {
			return errors.Join(applyErr, fmt.Errorf("target %s remains pending", wanted.Revision()))
		}
		_, err = fmt.Fprintln(out, "Manifest applied.")
		return err
	})
}
