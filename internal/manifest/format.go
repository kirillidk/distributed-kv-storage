package manifest

import (
	"fmt"
	"strings"
)

func FormatPlan(changes []EngineChange) string {
	var output strings.Builder
	restarts := 0
	for _, change := range changes {
		restart := change.Restart()
		fmt.Fprintf(&output, "shard_id=%q column=%q node_id=%q restart=%t\n", change.ShardID, change.ColumnID, change.NodeID, restart)
		if restart {
			restarts++
			if change.Current.Command[0] != change.Desired.Command[0] {
				fmt.Fprintf(&output, "  executable %q -> %q\n", change.Current.Command[0], change.Desired.Command[0])
			}
			before, after := change.Current.Command[1:], change.Desired.Command[1:]
			if len(before) == len(after) {
				for i, arg := range before {
					if arg == after[i] {
						continue
					}
					if i > 0 && before[i-1] == after[i-1] && strings.HasPrefix(before[i-1], "--") {
						fmt.Fprintf(&output, "  %q: %q -> %q\n", before[i-1], arg, after[i])
					} else {
						fmt.Fprintf(&output, "  argv[%d]: %q -> %q\n", i+1, arg, after[i])
					}
				}
			} else {
				fmt.Fprintf(&output, "  argv %q -> %q\n", before, after)
			}
		}
		if change.Current.RestartDelay != change.Desired.RestartDelay {
			fmt.Fprintf(&output, "  restart_delay %s -> %s\n", change.Current.RestartDelay, change.Desired.RestartDelay)
		}
		if change.Current.ShutdownTimeout != change.Desired.ShutdownTimeout {
			fmt.Fprintf(&output, "  shutdown_timeout %s -> %s\n", change.Current.ShutdownTimeout, change.Desired.ShutdownTimeout)
		}
	}
	fmt.Fprintf(&output, "%d engine restart(s), %d replica settings update(s)\n", restarts, len(changes))
	return output.String()
}
