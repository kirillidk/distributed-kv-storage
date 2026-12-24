//go:build unix

package main

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	enginev1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/engine/v1"
	kvv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/kv/v1"
	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"github.com/kirillidk/distributed-kv-storage/api/sharding"
	"google.golang.org/grpc/codes"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

const maxLoadRate = 10_000
const loadConcurrencyPerShard = 64

type sample struct {
	Requested int     `json:"requested"`
	Sent      int     `json:"sent"`
	Skipped   int     `json:"skipped"`
	OK        int     `json:"ok"`
	Failed    int     `json:"failed"`
	Timeouts  int     `json:"timeouts"`
	P95       float64 `json:"p95"`
}

type loadMetrics struct {
	pending   sample
	durations []time.Duration
}

// The manifest and the router share the lexicographically sorted shard order.
func (c *cluster) shardForKey(key string) *shard {
	return c.shards[sharding.ForKey([]byte(key), uint32(len(c.shards)))]
}

func exampleKey(prefix string, index, count int) string {
	for suffix := 0; ; suffix++ {
		key := fmt.Sprintf("%s/%d", prefix, suffix)
		if sharding.ForKey([]byte(key), uint32(count)) == uint32(index) {
			return key
		}
	}
}

// Distribute one stream of candidate keys across all shards. Scanning
// the same stream separately per shard makes setup quadratic in shard count.
func loadKeys(count, size int) [][]string {
	return keysByShard("load/key/", count, size)
}

func keysByShard(prefix string, count, size int) [][]string {
	keys := make([][]string, count)
	if size == 0 {
		return keys
	}
	for i := range keys {
		keys[i] = make([]string, 0, size)
	}
	for suffix, full := 0, 0; full < count; suffix++ {
		key := fmt.Sprintf("%s%d", prefix, suffix)
		i := sharding.ForKey([]byte(key), uint32(count))
		if len(keys[i]) == size {
			continue
		}
		keys[i] = append(keys[i], key)
		if len(keys[i]) == size {
			full++
		}
	}
	return keys
}

func (c *cluster) monitor(ctx context.Context) {
	tick := time.NewTicker(400 * time.Millisecond)
	defer tick.Stop()
	for {
		var probes sync.WaitGroup
		c.mu.Lock()
		for _, group := range c.shards {
			for _, r := range group.Replicas {
				probes.Go(func() { c.probe(ctx, group, r) })
			}
		}
		c.mu.Unlock()
		probes.Wait()
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (c *cluster) probe(parent context.Context, group *shard, r *replica) {
	c.mu.Lock()
	n := &c.nodes[r.Node]
	cmd, running := n.cmd, n.Running
	c.mu.Unlock()
	if !running {
		return
	}
	ctx, cancel := context.WithTimeout(parent, 350*time.Millisecond)
	defer cancel()
	ready, _ := health.NewHealthClient(r.engine).Check(ctx, &health.HealthCheckRequest{})
	role, _ := health.NewHealthClient(n.repl).Check(ctx, &health.HealthCheckRequest{Service: replv1.ReplService_ServiceDesc.ServiceName + "/" + group.ID})
	offset, err := enginev1.NewEngineServiceClient(r.engine).GetOffset(ctx, &enginev1.GetOffsetRequest{})
	c.mu.Lock()
	defer c.mu.Unlock()
	if cmd != n.cmd || !n.Running {
		return
	}
	r.Ready = ready.GetStatus() == health.HealthCheckResponse_SERVING
	leader := role.GetStatus() == health.HealthCheckResponse_SERVING
	if leader && !r.Leader {
		c.log(n.Name + " reports leadership for " + group.ID)
	}
	r.Leader = leader
	if err == nil {
		r.Offset = offset.GetOffset()
	}
}

// The route is learned from RPC results. Fault controls and node process state
// are deliberately outside the client routing path.
func (c *cluster) write(ctx context.Context, key, value string) error {
	return c.writeRequest(ctx, key, value, nil)
}

func (c *cluster) writeRequest(ctx context.Context, key, value string, onSend func()) error {
	if c.writeClient != nil {
		if onSend != nil {
			onSend()
		}
		_, err := c.writeClient.Set(ctx, &kvv1.SetRequest{Key: []byte(key), Value: []byte(value)})
		return err
	}

	group := c.shardForKey(key)
	group.routeMu.Lock()
	first := group.route
	group.routeMu.Unlock()
	var last error
	for attempt := 0; attempt < len(group.Replicas); attempt++ {
		index := (first + attempt) % len(group.Replicas)
		if err := ctx.Err(); err != nil {
			return status.FromContextError(err).Err()
		}
		call, cancel := context.WithTimeout(ctx, 350*time.Millisecond)
		if onSend != nil {
			onSend()
		}
		_, last = kvv1.NewKVServiceClient(group.Replicas[index].engine).Set(call, &kvv1.SetRequest{Key: []byte(key), Value: []byte(value)})
		cancel()
		group.routeMu.Lock()
		if last == nil {
			group.route = index
		} else if group.route == index {
			group.route = (index + 1) % len(group.Replicas)
		}
		group.routeMu.Unlock()
		if last == nil {
			return nil
		}
		// A deadline leaves the outcome uncertain. Return it to the caller and
		// use another replica for the next operation.
		if status.Code(last) != codes.Unavailable {
			return last
		}
	}
	return last
}

type reading struct {
	Node   string `json:"node"`
	Column string `json:"column,omitempty"`
	Value  string `json:"value"`
	Code   string `json:"code"`
}

func (c *cluster) read(ctx context.Context, key string) []reading {
	group := c.shardForKey(key)
	c.mu.Lock()
	replicas := group.Replicas
	nodes := c.nodes
	c.mu.Unlock()
	rows := make([]reading, len(replicas))
	var requests sync.WaitGroup
	for i, r := range replicas {
		requests.Go(func() {
			resp, err := kvv1.NewKVServiceClient(r.engine).Get(ctx, &kvv1.GetRequest{Key: []byte(key)})
			rows[i] = reading{Node: nodes[r.Node].Name, Column: r.Column, Value: string(resp.GetValue()), Code: status.Code(err).String()}
		})
	}
	requests.Wait()
	return rows
}

func (c *cluster) compare(ctx context.Context, key string) ([]reading, error) {
	if c.readAttached == nil {
		return c.read(ctx, key), nil
	}
	c.mu.Lock()
	replicas := c.shardForKey(key).Replicas
	rows := make([]reading, len(replicas))
	for i, r := range replicas {
		rows[i] = reading{Node: c.nodes[r.Node].Name, Column: r.Column, Code: codes.Unavailable.String()}
	}
	c.mu.Unlock()
	results, err := c.readAttached(ctx, key)
	if err != nil {
		return nil, err
	}
	byNode := make(map[string]reading, len(results))
	for _, row := range results {
		byNode[row.Node] = row
	}
	for i, row := range rows {
		if result, ok := byNode[row.Node]; ok {
			rows[i].Value, rows[i].Code = result.Value, result.Code
		}
	}
	return rows, nil
}

func (c *cluster) setRate(rate int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.rate == rate {
		return
	}
	c.rate = rate
	if rate == 0 {
		c.log("Load stopped")
	} else {
		c.log(fmt.Sprintf("Load set to %d attempts/s", rate))
	}
}

func (c *cluster) configureLoad(rate, keys, size int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if keys != c.keyCount {
		byShard := loadKeys(len(c.shards), keys)
		for index, group := range c.shards {
			group.LoadKeys = byShard[index]
		}
	}
	c.keyCount, c.valueBytes, c.rate = keys, size, rate
	c.log(fmt.Sprintf("Load set to %d attempts/s, %d keys per shard, %d bytes per value", rate, keys, size))
}

func (c *cluster) generateLoad(ctx context.Context) {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	pacer := time.NewTicker(10 * time.Millisecond)
	defer pacer.Stop()
	slots := make([]chan struct{}, len(c.shards))
	for i := range slots {
		slots[i] = make(chan struct{}, loadConcurrencyPerShard)
	}
	last := time.Now()
	var credit float64
	var seq uint64
	var pending sync.WaitGroup
	defer pending.Wait()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			c.mu.Lock()
			for _, group := range c.shards {
				m := &group.metrics
				if count := len(m.durations); count > 0 {
					slices.Sort(m.durations)
					m.pending.P95 = float64(m.durations[(count*95+99)/100-1]) / float64(time.Millisecond)
				}
				group.History = append(group.History, m.pending)
				if len(group.History) > 60 {
					group.History = slices.Delete(group.History, 0, 1)
				}
				m.pending = sample{}
				m.durations = m.durations[:0]
			}
			c.mu.Unlock()
		case <-pacer.C:
			now := time.Now()
			c.mu.Lock()
			rate := c.rate
			c.mu.Unlock()
			elapsed := now.Sub(last)
			last = now
			if rate == 0 {
				credit = 0
				continue
			}
			credit += float64(rate) * elapsed.Seconds()
			due := int(credit)
			credit -= float64(due)
			for range due {
				index := seq % uint64(len(c.shards))
				group, slot := c.shards[index], slots[index]
				c.mu.Lock()
				if c.rate == 0 {
					c.mu.Unlock()
					break
				}
				key := group.LoadKeys[(seq/uint64(len(c.shards)))%uint64(len(group.LoadKeys))]
				size := c.valueBytes
				group.metrics.pending.Requested++
				admitted := false
				select {
				case slot <- struct{}{}:
					c.activeLoad++
					admitted = true
				default:
					group.metrics.pending.Skipped++
				}
				c.mu.Unlock()
				seq++
				if !admitted {
					continue
				}
				value := fmt.Sprintf("%016d", seq)
				value += strings.Repeat("x", max(0, size-len(value)))
				pending.Go(func() {
					defer func() { <-slot }()
					start := time.Now()
					call, cancel := context.WithTimeout(ctx, time.Second)
					err := c.writeRequest(call, key, value, func() {
						c.mu.Lock()
						group.metrics.pending.Sent++
						c.mu.Unlock()
					})
					cancel()
					c.mu.Lock()
					defer c.mu.Unlock()
					c.activeLoad--
					switch status.Code(err) {
					case codes.DeadlineExceeded:
						group.metrics.pending.Failed++
						group.metrics.pending.Timeouts++
					case codes.OK:
						group.metrics.pending.OK++
						group.metrics.durations = append(group.metrics.durations, time.Since(start))
					default:
						group.metrics.pending.Failed++
					}
				})
			}
		}
	}
}
