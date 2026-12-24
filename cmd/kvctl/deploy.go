package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/chzyer/readline"
	"github.com/kirillidk/distributed-kv-storage/api/manifestauth"
	"github.com/kirillidk/distributed-kv-storage/internal/deploy"
	"github.com/kirillidk/distributed-kv-storage/internal/deploy/docker"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
)

const manifestUsage = "usage: kvctl manifest validate|expand -f PATH"
const clusterUsage = "usage: kvctl cluster render -f PATH, list, or status|logs|destroy ID"

func group(args []string, usage string, out io.Writer) (string, error) {
	if len(args) == 0 {
		return "", errors.New(usage)
	}
	if args[0] == "--help" || args[0] == "-h" || args[0] == "help" {
		fmt.Fprintln(out, usage)
		return "", flag.ErrHelp
	}
	return args[0], nil
}

func runManifest(args []string, out, diag io.Writer) error {
	action, err := group(args, manifestUsage, out)
	if err != nil {
		return err
	}
	if action != "validate" && action != "expand" {
		return fmt.Errorf("unknown manifest command %q", action)
	}
	flags := flagsFor("kvctl manifest "+action, diag)
	path := flags.String("f", "", "manifest path")
	if err := parseFlags(flags, args[1:], "usage: kvctl manifest "+action+" -f PATH", out); err != nil {
		return err
	}
	if *path == "" || flags.NArg() != 0 {
		return errors.New("exactly one -f PATH is required")
	}
	m, err := manifest.Load(*path)
	if err != nil {
		return err
	}
	if action == "expand" {
		data, err := m.ExpandedYAML()
		if err != nil {
			return err
		}
		_, err = out.Write(data)
		return err
	}
	replicas := 0
	for _, shard := range m.Shards {
		replicas += len(shard.Replicas)
	}
	_, err = fmt.Fprintf(out, "cluster_id=%s nodes=%d shards=%d replicas=%d revision=%s\n", m.ClusterID, len(m.Nodes), len(m.Shards), replicas, m.Revision())
	return err
}

// Used by the owning deployment inside the coordinator's network.
func runApprovedApply(ctx context.Context, args []string, in io.Reader, out, diag io.Writer) error {
	flags := flagsFor("kvctl internal apply", diag)
	path := flags.String("f", "", "")
	timeout := flags.Duration("timeout", 10*time.Minute, "")
	if err := flags.Parse(args); err != nil {
		return err
	}
	approval := os.Getenv(docker.ApprovalEnv)
	if *path == "" || (*path == docker.Pending && approval == "") || flags.NArg() != 0 || *timeout <= 0 {
		return errors.New("internal apply requires a manifest and an approved revision")
	}
	m, err := manifest.Load(*path)
	if err != nil {
		return err
	}
	node, err := m.FindNode(m.Coordinator())
	if err != nil {
		return err
	}
	wait, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	return applyDirect(wait, m, node, os.Getenv(manifestauth.TokenEnv), approval, in, out)
}

func runTopLevelUp(ctx context.Context, args []string, out, diag io.Writer) error {
	return runClusterSetup(ctx, "up", args, out, diag)
}

func runTopLevelApply(ctx context.Context, args []string, stdin *os.File, out, diag io.Writer) error {
	flags := flagsFor("kvctl apply", diag)
	path := flags.String("f", "", "manifest path")
	timeout := flags.Duration("timeout", 10*time.Minute, "operation timeout")
	if err := parseFlags(flags, args, "usage: kvctl apply -f PATH", out); err != nil {
		return err
	}
	if *path == "" || flags.NArg() != 0 {
		return errors.New("usage: kvctl apply -f PATH")
	}
	if *timeout <= 0 {
		return errors.New("timeout must be positive")
	}
	m, err := manifest.Load(*path)
	if err != nil {
		return err
	}
	store, err := deploy.NewStore()
	if err != nil {
		return err
	}
	wait, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	return store.Apply(wait, m, *timeout, stdin, out, diag)
}

func runTopLevelDown(ctx context.Context, args []string, out, diag io.Writer) error {
	flags := flagsFor("kvctl down", diag)
	if err := parseFlags(flags, args, "usage: kvctl down ID", out); err != nil {
		return err
	}
	if flags.NArg() != 1 {
		return errors.New("usage: kvctl down ID")
	}
	store, err := deploy.NewStore()
	if err != nil {
		return err
	}
	return store.Down(ctx, flags.Arg(0), false, out, diag)
}

func runCluster(ctx context.Context, args []string, stdin *os.File, out, diag io.Writer) error {
	action, err := group(args, clusterUsage, out)
	if err != nil {
		return err
	}
	if action == "up" || action == "down" {
		return errors.New("use kvctl " + action + " directly")
	}
	if action == "render" {
		return runClusterSetup(ctx, action, args[1:], out, diag)
	}
	flags := flagsFor("kvctl cluster "+action, diag)
	syntax := "usage: kvctl cluster " + action
	var id, node string
	var follow, yes bool
	switch action {
	case "list":
	case "status", "logs", "destroy":
		syntax += " ID"
		if len(args) > 1 && !strings.HasPrefix(args[1], "-") {
			id, args = args[1], args[1:]
		}
	default:
		return fmt.Errorf("unknown cluster command %q", action)
	}
	if action == "logs" {
		flags.StringVar(&node, "node", "", "limit logs to a manifest node ID")
		flags.BoolVar(&follow, "follow", false, "follow log output")
	}
	if action == "destroy" {
		flags.BoolVar(&yes, "yes", false, "confirm removal of all data of this deployment")
	}
	if err := parseFlags(flags, args[1:], syntax, out); err != nil {
		return err
	}
	if flags.NArg() != 0 || (action != "list" && id == "") {
		return errors.New(syntax)
	}
	if action == "destroy" && !yes {
		if stdin == nil || !readline.IsTerminal(int(stdin.Fd())) {
			return errors.New("cluster destroy requires --yes without a terminal")
		}
		fmt.Fprintf(diag, "Type the cluster ID %q to delete its data: ", id)
		line, err := bufio.NewReader(stdin).ReadString('\n')
		if err != nil || strings.TrimSpace(line) != id {
			return errors.New("cluster destruction cancelled")
		}
	}
	store, err := deploy.NewStore()
	if err != nil {
		return err
	}
	switch action {
	case "list":
		return store.List(ctx, out)
	case "status":
		call, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		return store.Status(call, id, out)
	case "logs":
		return store.Logs(ctx, id, node, follow, out, diag)
	default:
		return store.Down(ctx, id, action == "destroy", out, diag)
	}
}

func runClusterSetup(ctx context.Context, action string, args []string, out, diag io.Writer) error {
	flags := flagsFor("kvctl cluster "+action, diag)
	path := flags.String("f", "", "manifest path")
	options := docker.Options{}
	flags.IntVar(&options.ProxyPort, "proxy-port", 0, "proxy host port (initial default 9000)")
	flags.IntVar(&options.ClusterstatPort, "clusterstat-port", 0, "clusterstat host port (initial default 8080)")
	timeout := 5 * time.Minute
	var noUI bool
	if action == "up" {
		flags.BoolVar(&noUI, "no-ui", false, "skip starting the replica dashboard")
		flags.DurationVar(&timeout, "timeout", timeout, "deadline including image build and readiness")
	}
	command := "kvctl up"
	if action == "render" {
		command = "kvctl cluster render"
	}
	if err := parseFlags(flags, args, "usage: "+command+" -f PATH", out); err != nil {
		return err
	}
	if *path == "" || flags.NArg() != 0 {
		return errors.New("exactly one -f PATH is required")
	}
	if timeout <= 0 {
		return errors.New("timeout must be positive")
	}
	var portErr error
	flags.Visit(func(f *flag.Flag) {
		if f.Name == "proxy-port" && options.ProxyPort <= 0 || f.Name == "clusterstat-port" && options.ClusterstatPort <= 0 {
			portErr = errors.New("a specified host port must be positive")
		}
	})
	if portErr != nil {
		return portErr
	}
	if options.ProxyPort > 65535 || options.ClusterstatPort > 65535 {
		return errors.New("host ports must be at most 65535")
	}
	m, err := manifest.Load(*path)
	if err != nil {
		return err
	}
	options.Context, err = os.Getwd()
	if err != nil {
		return err
	}
	if action == "render" {
		data, err := docker.Render(m, options)
		if err != nil {
			return err
		}
		_, err = out.Write(data)
		return err
	}
	wait, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	store, err := deploy.NewStore()
	if err != nil {
		return err
	}
	if err := store.Up(wait, m, options, out, diag); err != nil || noUI {
		return err
	}
	url, err := store.StartDemo(wait, m.ClusterID, diag)
	if err != nil {
		return fmt.Errorf("cluster %q is running but the UI failed to start: %w (retry with kvctl demo %s)", m.ClusterID, err, m.ClusterID)
	}
	_, err = fmt.Fprintln(out, url)
	return err
}
