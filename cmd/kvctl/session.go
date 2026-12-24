package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/chzyer/readline"
	kvv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/kv/v1"
	"google.golang.org/grpc/status"
)

const helpText = `Command                       API (kv.v1.KVService) Result
set <key> <value> <ttl>       Set                   OK
get <key>                     Get                   value, expires_at
add <key> <value> <ttl>       Add                   success: true|false
replace <key> <value> <ttl>   Replace               success: true|false
delete <key>                  Delete                success: true|false
get-expire-time <key>         GetExpireTime         expires_at
incr <key> <delta>            Incr                  value
decr <key> <delta>            Decr                  value
help                          -                     show this help
exit | quit                   -                     exit kvctl

add creates an absent key; replace and delete require an existing key.
success is false if the condition is not met. Expired keys count as absent.
Values may contain spaces; double-quoted values support escapes and "".

TTL:
0                     store forever
1..2592000            relative TTL in seconds
greater than 2592000  Unix timestamp
expires_at is an absolute Unix timestamp in seconds, or 0 for no expiration.

Delta:
signed int64; incr adds delta, decr subtracts delta, 0 leaves the value unchanged
`

type lineReader interface {
	Readline() (string, error)
}

type commandExecutor struct {
	client  kvv1.KVServiceClient
	timeout time.Duration
	stdout  io.Writer
}

func newCommandExecutor(client kvv1.KVServiceClient, timeout time.Duration, stdout io.Writer) *commandExecutor {
	return &commandExecutor{client: client, timeout: timeout, stdout: stdout}
}

func runSession(reader lineReader, executor *commandExecutor, stderr io.Writer) error {
	for {
		line, err := reader.Readline()
		if errors.Is(err, readline.ErrInterrupt) || errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read command: %w", err)
		}

		exit, err := executor.execute(line)
		if err != nil {
			writeCommandError(stderr, err)
			continue
		}
		if exit {
			return nil
		}
	}
}

type kvCommand struct {
	name, key, value string
	ttl              uint64
	delta            int64
}

func parseKV(args []string) (kvCommand, error) {
	var command kvCommand
	if len(args) == 0 {
		return command, errors.New("command is required")
	}
	command.name = args[0]
	var syntax string
	var count int
	switch command.name {
	case "set", "add", "replace":
		syntax, count = " <key> <value> <ttl>", 4
	case "get", "delete", "get-expire-time":
		syntax, count = " <key>", 2
	case "incr", "decr":
		syntax, count = " <key> <delta>", 3
	case "help", "exit", "quit":
		count = 1
	default:
		return command, fmt.Errorf("unknown command %q", command.name)
	}
	if len(args) != count {
		return command, fmt.Errorf("usage: %s%s", command.name, syntax)
	}
	if count > 1 {
		command.key = args[1]
	}
	switch count {
	case 4:
		ttl, err := strconv.ParseUint(args[3], 10, 64)
		if err != nil {
			return command, fmt.Errorf("invalid ttl %q", args[3])
		}
		command.ttl, command.value = ttl, args[2]
	case 3:
		delta, err := strconv.ParseInt(args[2], 10, 64)
		if err != nil {
			return command, fmt.Errorf("invalid delta %q", args[2])
		}
		command.delta = delta
	}
	return command, nil
}

func (e *commandExecutor) execute(line string) (bool, error) {
	fields := strings.Fields(line)
	if len(fields) == 0 {
		return false, nil
	}
	if len(fields) >= 4 && (fields[0] == "set" || fields[0] == "add" || fields[0] == "replace") {
		value, err := parseValue(strings.Join(fields[2:len(fields)-1], " "))
		if err != nil {
			return false, err
		}
		fields = []string{fields[0], fields[1], value, fields[len(fields)-1]}
	}
	return e.executeArgs(fields)
}

func (e *commandExecutor) executeArgs(args []string) (bool, error) {
	command, err := parseKV(args)
	if err != nil {
		return false, err
	}
	return e.call(context.Background(), command)
}

func (e *commandExecutor) call(parent context.Context, command kvCommand) (bool, error) {
	ctx, cancel := context.WithTimeout(parent, e.timeout)
	defer cancel()
	key, value := []byte(command.key), []byte(command.value)
	switch command.name {
	case "set":
		_, err := e.client.Set(ctx, &kvv1.SetRequest{Key: key, Value: value, Ttl: command.ttl})
		if err != nil {
			return false, err
		}
		_, err = fmt.Fprintln(e.stdout, "OK")
		return false, err
	case "add":
		res, err := e.client.Add(ctx, &kvv1.AddRequest{Key: key, Value: value, Ttl: command.ttl})
		if err != nil {
			return false, err
		}
		_, err = fmt.Fprintf(e.stdout, "success: %t\n", res.GetSuccess())
		return false, err
	case "replace":
		res, err := e.client.Replace(ctx, &kvv1.ReplaceRequest{Key: key, Value: value, Ttl: command.ttl})
		if err != nil {
			return false, err
		}
		_, err = fmt.Fprintf(e.stdout, "success: %t\n", res.GetSuccess())
		return false, err
	case "get":
		res, err := e.client.Get(ctx, &kvv1.GetRequest{Key: key})
		if err != nil {
			return false, err
		}
		_, err = fmt.Fprintf(e.stdout, "value: %q\nexpires_at: %d\n", string(res.GetValue()), res.GetExpiresAt())
		return false, err
	case "delete":
		res, err := e.client.Delete(ctx, &kvv1.DeleteRequest{Key: key})
		if err != nil {
			return false, err
		}
		_, err = fmt.Fprintf(e.stdout, "success: %t\n", res.GetSuccess())
		return false, err
	case "get-expire-time":
		res, err := e.client.GetExpireTime(ctx, &kvv1.GetExpireTimeRequest{Key: key})
		if err != nil {
			return false, err
		}
		_, err = fmt.Fprintf(e.stdout, "expires_at: %d\n", res.GetExpiresAt())
		return false, err
	case "incr":
		res, err := e.client.Incr(ctx, &kvv1.IncrRequest{Key: key, Delta: command.delta})
		if err != nil {
			return false, err
		}
		_, err = fmt.Fprintf(e.stdout, "value: %d\n", res.GetValue())
		return false, err
	case "decr":
		res, err := e.client.Decr(ctx, &kvv1.DecrRequest{Key: key, Delta: command.delta})
		if err != nil {
			return false, err
		}
		_, err = fmt.Fprintf(e.stdout, "value: %d\n", res.GetValue())
		return false, err
	case "help":
		_, err := fmt.Fprint(e.stdout, helpText)
		return false, err
	case "exit", "quit":
		return true, nil
	}
	return false, fmt.Errorf("unknown command %q", command.name)
}

func parseValue(value string) (string, error) {
	if !strings.HasPrefix(value, `"`) {
		return value, nil
	}
	unquoted, err := strconv.Unquote(value)
	if err != nil {
		return "", fmt.Errorf("invalid quoted value: %w", err)
	}
	return unquoted, nil
}

func writeCommandError(w io.Writer, err error) {
	if rpcStatus, ok := status.FromError(err); ok {
		fmt.Fprintf(w, "error: %s: %s\n", rpcStatus.Code(), rpcStatus.Message())
		return
	}
	fmt.Fprintln(w, "error:", err)
}
