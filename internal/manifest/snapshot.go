package manifest

import (
	"context"
	"errors"
	"os"
	"time"
)

// WatchColumns receives approved topology changes published atomically by
// kvctl. Raft still determines when each new voter is active.
func WatchColumns(ctx context.Context, base *Manifest, path string, apply func(*ColumnAdditionPlan) error) error {
	tick := time.NewTicker(150 * time.Millisecond)
	defer tick.Stop()
	var last os.FileInfo
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
		info, err := os.Stat(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if last != nil && os.SameFile(last, info) {
			continue
		}
		desired, err := Load(path)
		if err != nil {
			return err
		}
		last = info
		if base.TopologyRevision() == desired.TopologyRevision() {
			continue
		}
		plan, err := ColumnTopology(base, desired)
		if err != nil {
			return err
		}
		if err := apply(plan); err != nil {
			return err
		}
		base = desired
	}
}
