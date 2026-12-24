package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/kirillidk/distributed-kv-storage/api/manifestauth"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"github.com/kirillidk/distributed-kv-storage/internal/repl"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == repl.EngineGuardCommand {
		if err := repl.RunEngineGuard(os.Args[2:]); err != nil {
			var exit *exec.ExitError
			if errors.As(err, &exit) && exit.ExitCode() > 0 {
				os.Exit(exit.ExitCode())
			}
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := run(os.Args[1:], logger); err != nil {
		logger.Error("repl failed", "error", err)
		os.Exit(1)
	}
}

func run(args []string, logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if len(args) > 0 && args[0] == "--learner" {
		return runLearner(ctx, args[1:], logger)
	}
	flags := flag.NewFlagSet("repl", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	manifestPath := flags.String("manifest", "", "path to the cluster YAML manifest")
	nodeID := flags.String("node-id", "", "ID of the local node")
	stateDir := flags.String("state-dir", "", "persistent manifest state directory (default PATH.repl-state)")
	watchPath := flags.String("watch-manifest", "", "local controller topology snapshot")
	columnPath := flags.String("column-manifest", "", "trusted candidate for a single column expansion")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *manifestPath == "" || *nodeID == "" || flags.NArg() != 0 {
		return errors.New("usage: repl --manifest PATH --node-id ID")
	}

	topology, err := manifest.Load(*manifestPath)
	if err != nil {
		return err
	}
	if ctx.Err() != nil {
		return nil
	}
	if *stateDir == "" {
		*stateDir = *manifestPath + ".repl-state"
	}
	var column *manifest.Manifest
	if *columnPath != "" {
		column, err = manifest.Load(*columnPath)
		if err != nil {
			return err
		}
	}
	if err := repl.RunWithColumn(ctx, topology, column, *watchPath, *nodeID, *stateDir, os.Getenv(manifestauth.TokenEnv), logger); err != nil {
		return fmt.Errorf("supervise node %q: %w", *nodeID, err)
	}
	return nil
}

func runLearner(ctx context.Context, args []string, logger *slog.Logger) error {
	flags := flag.NewFlagSet("repl learner", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	manifestPath := flags.String("manifest", "", "trusted expanded manifest containing the learner")
	stateDir := flags.String("state-dir", "", "persistent manifest state directory")
	watchPath := flags.String("watch-manifest", "", "additional approved topology")
	clusterID := flags.String("cluster-id", "", "cluster ID")
	shardID := flags.String("shard-id", "", "shard ID")
	nodeID := flags.String("node-id", "", "learner node ID")
	replListen := flags.String("repl-listen", "", "learner repl listen address")
	replConnect := flags.String("repl-connect", "", "learner repl advertised address")
	engineAddress := flags.String("engine-address", "", "learner engine address")
	dataDir := flags.String("data-dir", "", "learner WAL directory")
	var command []string
	flags.Func("engine-command", "engine executable and arguments, repeat for each argument", func(value string) error {
		command = append(command, value)
		return nil
	})
	var source []repl.LearnerPeer
	flags.Func("source-peer", "source voter in ID=HOST:PORT form", func(value string) error {
		parts := strings.SplitN(value, "=", 2)
		if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
			return fmt.Errorf("source-peer must be ID=HOST:PORT")
		}
		source = append(source, repl.LearnerPeer{ID: parts[0], ReplAddr: parts[1]})
		return nil
	})
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *manifestPath != "" {
		if *nodeID == "" || flags.NArg() != 0 {
			return errors.New("usage: repl --learner --manifest PATH --node-id ID")
		}
		topology, err := manifest.Load(*manifestPath)
		if err != nil {
			return err
		}
		return repl.RunWatchingLearner(ctx, topology, *watchPath, *nodeID, *stateDir, os.Getenv(manifestauth.TokenEnv), logger)
	}
	if flags.NArg() != 0 || len(command) == 0 {
		return errors.New("usage: repl --learner --cluster-id ID --shard-id ID --node-id ID --repl-listen HOST:PORT --repl-connect HOST:PORT --engine-address HOST:PORT --engine-command ARG... --source-peer ID=HOST:PORT --data-dir PATH")
	}
	engine := manifest.Engine{ConnectAddr: *engineAddress, Command: command,
		RestartDelay: manifest.Duration{Duration: time.Second}, ShutdownTimeout: manifest.Duration{Duration: 5 * time.Second}}
	voters := make([]string, 0, len(source))
	for _, peer := range source {
		voters = append(voters, peer.ID)
	}
	return repl.RunLearner(ctx, repl.LearnerConfig{ClusterID: *clusterID, ShardID: *shardID, NodeID: *nodeID,
		ReplListen: *replListen, ReplConnect: *replConnect, Engine: engine, DataDir: *dataDir, Source: source, Voters: voters}, os.Getenv(manifestauth.TokenEnv), logger)
}
