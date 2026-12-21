package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"github.com/kirillidk/distributed-kv-storage/internal/repl"
)

func runManifest(ctx context.Context, args []string, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: repl manifest expand|plan|apply")
	}
	switch args[0] {
	case "expand":
		flags := flag.NewFlagSet("repl manifest expand", flag.ContinueOnError)
		path := flags.String("manifest", "", "path to the cluster YAML manifest")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		if *path == "" || flags.NArg() != 0 {
			return errors.New("usage: repl manifest expand --manifest PATH")
		}
		m, err := manifest.Load(*path)
		if err != nil {
			return err
		}
		data, err := m.ExpandedYAML()
		if err != nil {
			return err
		}
		_, err = out.Write(data)
		return err
	case "plan", "apply":
		return runManifestChange(ctx, args[0], args[1:], out)
	default:
		return fmt.Errorf("unknown manifest command %q", args[0])
	}
}

func runManifestChange(ctx context.Context, action string, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("repl manifest "+action, flag.ContinueOnError)
	have := flags.String("current", "", "path to the current YAML manifest")
	want := flags.String("desired", "", "path to the desired YAML manifest")
	var batch uint
	var timeout time.Duration
	if action == "apply" {
		flags.UintVar(&batch, "batch-size", 0, "maximum distinct shards per batch (default 4, maximum 16)")
		flags.DurationVar(&timeout, "timeout", 10*time.Minute, "how long the CLI waits for completion")
	}
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *have == "" || *want == "" || flags.NArg() != 0 {
		return fmt.Errorf("usage: repl manifest %s --current PATH --desired PATH", action)
	}
	if action == "apply" && (batch > 16 || timeout <= 0) {
		return errors.New("batch-size must be at most 16 and timeout must be positive")
	}
	current, err := manifest.Load(*have)
	if err != nil {
		return err
	}
	desired, err := manifest.Load(*want)
	if err != nil {
		return err
	}
	changes, planErr := manifest.Plan(current, desired)
	column, columnErr := manifest.ColumnAddition(current, desired)
	if action == "plan" {
		if planErr != nil {
			if columnErr != nil {
				return planErr
			}
			_, err := io.WriteString(out, manifest.FormatColumnAddition(column))
			return err
		}
		_, err := io.WriteString(out, manifest.FormatPlan(changes))
		return err
	}
	wait, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if planErr != nil {
		if columnErr != nil {
			return planErr
		}
		return repl.ApplyColumn(wait, current, desired, os.Getenv(repl.ManifestTokenEnv), uint32(batch), func(message string) {
			fmt.Fprintln(out, message)
		})
	}
	return repl.ApplyManifest(wait, current, desired, os.Getenv(repl.ManifestTokenEnv), uint32(batch), func(op *replv1.ManifestOperation) {
		phase := strings.ToLower(strings.TrimPrefix(op.Phase.String(), "MANIFEST_OPERATION_PHASE_"))
		fmt.Fprintf(out, "revision %s generation %d %s (%d/%d)\n", op.Revision, op.Generation, phase, op.Completed, op.Total)
	})
}
