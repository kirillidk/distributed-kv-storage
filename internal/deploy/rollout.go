package deploy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"strconv"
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
			return nil, err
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

func (s *Store) Plan(ctx context.Context, wanted *manifest.Manifest, out io.Writer) error {
	return s.withProject(ctx, wanted.ClusterID, false, func(p *project) error {
		if err := p.checkFiles(); err != nil {
			return err
		}
		current, err := p.manifest(currentFile)
		if err != nil {
			return err
		}
		source := "local snapshot (stopped)"
		containers, err := p.docker.Containers(ctx)
		if err != nil && p.state.Lifecycle != "stopped" {
			return err
		}
		if len(containers) > 0 {
			remote, err := p.manifestStatus(ctx, current, "")
			if err != nil {
				return err
			}
			current, err = p.reconcile(current, remote)
			if err != nil {
				return err
			}
			source = "verified against coordinator"
		}
		changes, err := manifest.Plan(current, wanted)
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "current=%s desired=%s (%s)\n", current.Revision(), wanted.Revision(), source)
		_, err = io.WriteString(out, manifest.FormatPlan(changes))
		return err
	})
}

func (s *Store) Apply(ctx context.Context, wanted *manifest.Manifest, batch uint, timeout time.Duration, out, diag io.Writer) error {
	return s.withProject(ctx, wanted.ClusterID, false, func(p *project) error {
		if err := p.checkFiles(); err != nil {
			return err
		}
		current, err := p.manifest(currentFile)
		if err != nil {
			return err
		}
		if _, err = manifest.Plan(current, wanted); err != nil {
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
		changes, err := manifest.Plan(current, wanted)
		if err != nil {
			return err
		}
		op := remote.GetOperation()
		if (op.GetPhase() == running || op.GetPhase() == failed) && wanted.Revision() != op.GetRevision() {
			return fmt.Errorf("retry the accepted target %s before applying another revision", op.GetRevision())
		}
		if len(changes) == 0 {
			_, err = io.WriteString(out, manifest.FormatPlan(changes))
			return err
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
		args := []string{"exec", "-T", docker.NodeService(current.Coordinator()), "repl", "manifest", "apply", "--current", docker.Current, "--desired", docker.Pending, "--timeout", timeout.String()}
		if batch != 0 {
			args = append(args, "--batch-size", strconv.FormatUint(uint64(batch), 10))
		}
		wait, cancel := context.WithTimeout(ctx, timeout)
		applyErr := p.docker.Compose(wait, "", diag, diag, args...)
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
		_, err = io.WriteString(out, manifest.FormatPlan(changes))
		return err
	})
}
