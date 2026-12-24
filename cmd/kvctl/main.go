package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/chzyer/readline"
	kvv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/kv/v1"
	"github.com/kirillidk/distributed-kv-storage/internal/deploy"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const usage = `usage: kvctl (--address HOST:PORT | --cluster ID) [--timeout DURATION] COMMAND [ARGS...]
       kvctl -i (--cluster ID | --address HOST:PORT)
       kvctl up -f PATH [--no-ui]
       kvctl apply -f PATH | kvctl down ID
       kvctl demo ID | kvctl demo stop ID
       kvctl manifest COMMAND
       kvctl cluster COMMAND

Use 'kvctl --help', 'kvctl manifest --help' or 'kvctl cluster --help'.
Omitting COMMAND with --address opens the interactive session.
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr); err != nil {
		writeCommandError(os.Stderr, err)
		os.Exit(1)
	}
}

func flagsFor(name string, diag io.Writer) *flag.FlagSet {
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.SetOutput(diag)
	flags.Usage = func() {}
	return flags
}

func parseFlags(flags *flag.FlagSet, args []string, usage string, out io.Writer) error {
	err := flags.Parse(args)
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(out, usage)
		flags.SetOutput(out)
		flags.PrintDefaults()
	}
	return err
}

func run(ctx context.Context, args []string, stdin *os.File, stdout, stderr io.Writer) error {
	if err := dispatch(ctx, args, stdin, stdout, stderr); !errors.Is(err, flag.ErrHelp) {
		return err
	}
	return nil
}

func dispatch(ctx context.Context, args []string, stdin *os.File, stdout, stderr io.Writer) error {
	if len(args) > 0 {
		switch args[0] {
		case "up":
			return runTopLevelUp(ctx, args[1:], stdout, stderr)
		case "apply":
			return runTopLevelApply(ctx, args[1:], stdin, stdout, stderr)
		case "down":
			return runTopLevelDown(ctx, args[1:], stdout, stderr)
		case "demo":
			return runDemo(ctx, args[1:], stdout, stderr)
		case "_apply":
			return runApprovedApply(ctx, args[1:], stdin, stdout, stderr)
		case "manifest":
			return runManifest(args[1:], stdout, stderr)
		case "cluster":
			return runCluster(ctx, args[1:], stdin, stdout, stderr)
		}
	}
	flags := flagsFor("kvctl", stderr)
	address := flags.String("address", "", "KVService gRPC address")
	cluster := flags.String("cluster", "", "cluster ID")
	timeout := flags.Duration("timeout", 3*time.Second, "RPC timeout")
	interactive := flags.Bool("interactive", false, "open an interactive session")
	flags.BoolVar(interactive, "i", false, "open an interactive session")
	if err := parseFlags(flags, args, usage, stdout); err != nil {
		return err
	}
	if (*address == "") == (*cluster == "") {
		return errors.New("choose exactly one of --address and --cluster")
	}
	if *timeout <= 0 {
		return errors.New("timeout must be positive")
	}

	var kv kvCommand
	if command := flags.Args(); len(command) != 0 {
		if *interactive {
			return errors.New("--interactive cannot be combined with a command")
		}
		var err error
		kv, err = parseKV(command)
		if err != nil {
			return err
		}
		if kv.name == "help" {
			fmt.Fprint(stdout, helpText)
			return nil
		}
	} else if *cluster != "" && !*interactive {
		return errors.New("use -i to open an interactive session with --cluster, or specify a KV command")
	}

	if *cluster != "" {
		store, err := deploy.NewStore()
		if err != nil {
			return err
		}
		*address, err = store.ProxyAddress(*cluster)
		if err != nil {
			return err
		}
	}
	host, port, err := net.SplitHostPort(*address)
	n, portErr := strconv.Atoi(port)
	if err != nil || portErr != nil || host == "" || n < 1 || n > 65535 {
		return fmt.Errorf("expected --address HOST:PORT, got %q", *address)
	}
	conn, err := grpc.NewClient(*address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return fmt.Errorf("create client: %w", err)
	}
	defer conn.Close()
	executor := newCommandExecutor(kvv1.NewKVServiceClient(conn), *timeout, stdout)
	if kv.name != "" {
		_, err := executor.call(ctx, kv)
		return err
	}

	prompt, err := readline.NewEx(&readline.Config{
		Prompt: "kv> ", HistoryLimit: 100, InterruptPrompt: "^C", EOFPrompt: "^D",
		Stdin: stdin, Stdout: stdout, Stderr: stderr,
	})
	if err != nil {
		return fmt.Errorf("create prompt: %w", err)
	}
	defer prompt.Close()
	stop := context.AfterFunc(ctx, func() { _ = prompt.Close() })
	defer stop()
	err = runSession(prompt, executor, stderr)
	if ctx.Err() != nil {
		return nil
	}
	return err
}
