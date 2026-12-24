//go:build unix

package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	kvv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/kv/v1"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Leave time for local WAL sync and membership changes on the demo laptop.
const finalLoadRate = 12
const finalSeedKeys = 256

func seedFinal(ctx context.Context, proxy, manifestPath string) error {
	if proxy == "" {
		return errors.New("--seed-final requires --proxy-address")
	}
	m, err := manifest.Load(manifestPath)
	if err != nil {
		return err
	}
	conn, err := grpc.NewClient(proxy, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	client := kvv1.NewKVServiceClient(conn)
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	run, fail := context.WithCancelCause(ctx)
	defer fail(nil)
	set := func(key string, value []byte) error {
		call, cancel := context.WithTimeout(run, 3*time.Second)
		defer cancel()
		_, err := client.Set(call, &kvv1.SetRequest{Key: []byte(key), Value: value})
		if err != nil {
			return fmt.Errorf("write %q via proxy: %w", key, err)
		}
		return nil
	}

	const order = `{"sku":"DEMO-001","status":"paid","warehouse":"north"}`
	start := "{\"orders\":[" + strings.Repeat(order+",", 70) + order + "],\"padding\":\""
	const end = "\"}"
	payload := []byte(start + strings.Repeat("x", 4096-len(start)-len(end)) + end)
	sets := keysByShard("seed/order/", len(m.Shards), finalSeedKeys)
	var workers sync.WaitGroup
	for _, keys := range sets {
		const concurrency = 4
		for worker := range concurrency {
			workers.Go(func() {
				for i := worker; i < len(keys) && run.Err() == nil; i += concurrency {
					if err := set(keys[i], payload); err != nil {
						fail(err)
						return
					}
				}
			})
		}
	}
	workers.Wait()
	if err := context.Cause(run); err != nil {
		return err
	}
	for _, item := range []struct{ key, value string }{
		{"order-0", "paid"}, {"order-1", "packed"}, {"order-3", "shipped"},
	} {
		if err := set(item.key, []byte(item.value)); err != nil {
			return err
		}
	}
	fmt.Printf("Loaded %d JSON values of %d bytes on each of %d shards and 3 control keys via %s\n",
		finalSeedKeys, len(payload), len(sets), proxy)
	return nil
}
