//go:build unix

package main

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	enginev1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/engine/v1"
	kvv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/kv/v1"
	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"google.golang.org/grpc/codes"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

type sample struct {
	OK     int     `json:"ok"`
	Failed int     `json:"failed"`
	P95    float64 `json:"p95"`
}

type loadMetrics struct {
	history   []sample
	pending   sample
	durations []time.Duration
}

func (c *cluster) monitor(ctx context.Context) {
	tick := time.NewTicker(400 * time.Millisecond)
	defer tick.Stop()
	for {
		var probes sync.WaitGroup
		for i := range c.nodes {
			probes.Go(func() { c.probe(ctx, i) })
		}
		probes.Wait()
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (c *cluster) probe(parent context.Context, i int) {
	c.mu.Lock()
	n := &c.nodes[i]
	cmd, running := n.cmd, n.Running
	c.mu.Unlock()
	if !running {
		return
	}
	ctx, cancel := context.WithTimeout(parent, 350*time.Millisecond)
	defer cancel()
	ready, _ := health.NewHealthClient(n.engine).Check(ctx, &health.HealthCheckRequest{})
	role, _ := health.NewHealthClient(n.repl).Check(ctx, &health.HealthCheckRequest{Service: replv1.ReplService_ServiceDesc.ServiceName})
	offset, err := enginev1.NewEngineServiceClient(n.engine).GetOffset(ctx, &enginev1.GetOffsetRequest{})
	c.mu.Lock()
	defer c.mu.Unlock()
	if cmd != n.cmd || !n.Running {
		return
	}
	n.Ready = ready.GetStatus() == health.HealthCheckResponse_SERVING
	leader := role.GetStatus() == health.HealthCheckResponse_SERVING
	if leader && !n.Leader {
		c.log(n.Name + " сообщает о лидерстве")
	}
	n.Leader = leader
	if err == nil {
		n.Offset = offset.GetOffset()
	}
}

// An isolated old leader can still advertise itself. Prefer the leader with
// the most connected live peers. Only the actual Set RPC can confirm commit.
func (c *cluster) write(ctx context.Context, key, value string) error {
	c.mu.Lock()
	target, most := -1, -1
	for i, n := range c.nodes {
		if !n.Leader || !n.Running {
			continue
		}
		peers := 0
		for _, l := range c.links {
			if l.Up && (l.A == i || l.B == i) && c.nodes[l.A].Running && c.nodes[l.B].Running {
				peers++
			}
		}
		if peers > most {
			target, most = i, peers
		}
	}
	c.mu.Unlock()
	if target < 0 {
		return status.Error(codes.Unavailable, "лидер ещё не доступен")
	}
	_, err := kvv1.NewKVServiceClient(c.nodes[target].engine).Set(ctx, &kvv1.SetRequest{Key: []byte(key), Value: []byte(value)})
	return err
}

type reading struct {
	Node  string `json:"node"`
	Value string `json:"value"`
	Code  string `json:"code"`
}

func (c *cluster) read(ctx context.Context, key string) []reading {
	rows := make([]reading, nodeCount)
	var requests sync.WaitGroup
	for i := range c.nodes {
		requests.Go(func() {
			n := &c.nodes[i]
			resp, err := kvv1.NewKVServiceClient(n.engine).Get(ctx, &kvv1.GetRequest{Key: []byte(key)})
			rows[i] = reading{fmt.Sprintf("node-%d", i+1), string(resp.GetValue()), status.Code(err).String()}
		})
	}
	requests.Wait()
	return rows
}

func (c *cluster) setRate(rate int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.rate == rate {
		return
	}
	c.rate = rate
	if rate == 0 {
		c.ticker.Stop()
		c.log("Нагрузка остановлена")
	} else {
		c.ticker.Reset(time.Second / time.Duration(rate))
		c.log(fmt.Sprintf("Нагрузка: %d записей/с", rate))
	}
}

func (c *cluster) generateLoad(ctx context.Context) {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	var seq uint64
	var pending sync.WaitGroup
	defer pending.Wait()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			c.mu.Lock()
			m := &c.metrics
			if count := len(m.durations); count > 0 {
				slices.Sort(m.durations)
				m.pending.P95 = float64(m.durations[(count*95+99)/100-1]) / float64(time.Millisecond)
			}
			m.history = append(m.history, m.pending)
			if len(m.history) > 60 {
				m.history = slices.Delete(m.history, 0, 1)
			}
			m.pending = sample{}
			m.durations = m.durations[:0]
			c.mu.Unlock()
		case <-c.ticker.C:
			seq++
			value := strconv.FormatUint(seq, 10)
			pending.Go(func() {
				start := time.Now()
				call, cancel := context.WithTimeout(ctx, time.Second)
				err := c.write(call, "load/sequence", value)
				cancel()
				c.mu.Lock()
				defer c.mu.Unlock()
				if err != nil {
					c.metrics.pending.Failed++
				} else {
					c.metrics.pending.OK++
				}
				c.metrics.durations = append(c.metrics.durations, time.Since(start))
			})
		}
	}
}
