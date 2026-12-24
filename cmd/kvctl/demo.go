package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/kirillidk/distributed-kv-storage/internal/deploy"
)

const demoUsage = "usage: kvctl demo ID | kvctl demo stop ID"

func runDemo(ctx context.Context, args []string, out, diag io.Writer) error {
	action, err := group(args, demoUsage, out)
	if err != nil {
		return err
	}
	stopping := action == "stop"
	if stopping {
		args = args[1:]
	}
	if len(args) != 1 || strings.HasPrefix(args[0], "-") {
		return errors.New(demoUsage)
	}
	id := args[0]
	store, err := deploy.NewStore()
	if err != nil {
		return err
	}
	if stopping {
		if err := store.StopDemo(ctx, id); err != nil {
			return err
		}
		_, err = fmt.Fprintf(out, "demo=%s stopped\n", id)
		return err
	}
	url, err := store.StartDemo(ctx, id, diag)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, url)
	return err
}
