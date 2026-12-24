package manifest

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"strings"
)

// Approval identifies the exact transition already confirmed in kvctl when it
// invokes kvctl inside the coordinator container.
func Approval(current string, generation uint64, desired string) string {
	return fmt.Sprintf("%s:%d:%s", current, generation, desired)
}

// Confirm writes the entire diff before waiting for an explicit yes.
func Confirm(ctx context.Context, in io.Reader, out io.Writer, diff string) (bool, error) {
	if _, err := io.WriteString(out, diff+"Apply changes? [y/N] "); err != nil {
		return false, err
	}
	if in == nil {
		return false, fmt.Errorf("confirmation requires input")
	}
	type answer struct {
		line string
		err  error
	}
	ch := make(chan answer, 1)
	go func() {
		line, err := bufio.NewReader(in).ReadString('\n')
		ch <- answer{line, err}
	}()
	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case a := <-ch:
		if a.err != nil && a.err != io.EOF {
			return false, a.err
		}
		switch strings.ToLower(strings.TrimSpace(a.line)) {
		case "y", "yes":
			return true, nil
		default:
			_, err := fmt.Fprintln(out, "Cancelled.")
			return false, err
		}
	}
}
