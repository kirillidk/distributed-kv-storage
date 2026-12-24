//go:build unix

package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	enginev1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/engine/v1"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

type proofResult struct {
	Shard    string    `json:"shard"`
	Key      string    `json:"key"`
	Value    string    `json:"value"`
	Readings []reading `json:"readings"`
}

const proofIdleTimeout = 40 * time.Second

type replicaProgress struct {
	Shard   string `json:"shard"`
	Node    string `json:"node"`
	Applied uint64 `json:"applied"`
	Target  uint64 `json:"target"`
	Ready   bool   `json:"ready"`
	Code    string `json:"code"`
}

type proofState struct {
	Stage    string            `json:"stage"`
	Message  string            `json:"message"`
	Results  []proofResult     `json:"results"`
	Recovery []replicaProgress `json:"recovery"`
}

func (c *cluster) restore() error {
	var failures error
	for i := range c.nodes {
		if !c.directPeers {
			failures = errors.Join(failures, c.setNetwork(i, true))
		}
		failures = errors.Join(failures, c.start(i))
	}
	return failures
}

func (c *cluster) stopAll(ctx context.Context) error {
	for i := range c.nodes {
		if err := c.kill(i); err != nil {
			return err
		}
	}
	for i := range c.nodes {
		c.mu.Lock()
		n := &c.nodes[i]
		exited, waiting := n.exited, n.cmd != nil
		c.mu.Unlock()
		if waiting {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-exited:
			}
		}
	}
	return nil
}

// Called while the HTTP control mutex is held.
func (c *cluster) beginProof() {
	c.mu.Lock()
	c.busy = true
	c.rate = 0
	c.proof = proofState{Stage: "writing", Message: "Ожидаем завершения нагрузки и подтверждаем контрольные записи"}
	c.log("Durability check started")
	c.mu.Unlock()
	c.workers.Go(func() {
		ctx, cancel := context.WithCancel(c.ctx)
		defer cancel()
		err := c.proveDurability(ctx)
		if err != nil && c.ctx.Err() == nil {
			err = errors.Join(err, c.restore())
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		c.busy = false
		if err != nil {
			c.log("Durability check failed during stage " + c.proof.Stage)
			c.proof.Stage = "failed"
			c.proof.Message = "Проверка не завершена: " + err.Error()
		}
	})
}

func (c *cluster) proveDurability(ctx context.Context) error {
	drain, cancel := context.WithTimeout(ctx, 10*time.Second)
	err := waitFor(drain, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.activeLoad == 0
	})
	cancel()
	if err != nil {
		return fmt.Errorf("завершение запросов нагрузки: %w", err)
	}
	if err := c.restore(); err != nil {
		return fmt.Errorf("подготовка узлов: %w", err)
	}
	c.mu.Lock()
	c.proof.Stage = "recovering"
	c.mu.Unlock()
	if err := c.waitForRecovery(ctx, nil, nil, proofIdleTimeout); err != nil {
		return fmt.Errorf("подготовка узлов перед контрольной записью: %w", err)
	}
	c.mu.Lock()
	c.proof.Stage = "writing"
	c.proof.Message = "Узлы готовы. Подтверждаем контрольные записи"
	c.mu.Unlock()

	results := make([]proofResult, len(c.shards))
	stamp := time.Now().UnixNano()
	for i, group := range c.shards {
		key := exampleKey(fmt.Sprintf("demo/durable/%d", stamp), i, len(c.shards))
		value := fmt.Sprintf("saved-%s-%d", group.ID, stamp)
		if err := c.writeProofKey(ctx, group, key, value); err != nil {
			return fmt.Errorf("контрольная запись %s: %w", group.ID, err)
		}

		results[i] = proofResult{Shard: group.ID, Key: key, Value: value}
	}
	// Let the leader disseminate the commit boundary to its followers before
	// stopping the whole cluster. Every possible new leader can then replay
	// the control record without waiting for a proposal in the next term.
	if err := c.waitForRecovery(ctx, results, nil, proofIdleTimeout); err != nil {
		return fmt.Errorf("применение контрольных записей перед остановкой: %w", err)
	}
	// Engine offsets measure applied payload bytes, independently of WAL framing.
	// Capture the largest applied offset per shard before the cold restart.
	targets := make(map[string]uint64, len(c.shards))
	// Use the last successful poll. A fresh RPC can fail and lose the target.
	c.mu.Lock()
	for _, replica := range c.proof.Recovery {
		targets[replica.Shard] = max(targets[replica.Shard], replica.Applied)
	}

	c.proof.Results = results
	c.proof.Stage = "stopping"
	c.proof.Message = "Контрольные записи подтверждены. Останавливаем все процессы узлов"
	c.mu.Unlock()
	stopCtx, stopNodes := context.WithTimeout(ctx, 10*time.Second)
	err = c.stopAll(stopCtx)
	stopNodes()
	if err != nil {
		return fmt.Errorf("остановка процессов: %w", err)
	}

	c.mu.Lock()
	c.proof.Stage = "stopped"
	c.proof.Recovery = nil
	c.proof.Message = "Все узлы остановлены. Данные сохранены в WAL"
	c.log("All nodes stopped for the durability check")
	c.mu.Unlock()
	// Keep the fully stopped cluster visible for one UI polling interval.
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
	}
	c.mu.Lock()
	c.proof.Stage = "starting"
	c.proof.Message = "Запускаем узлы с прежними каталогами и читаем контрольные ключи"
	c.mu.Unlock()
	if err := c.restore(); err != nil {
		return err
	}
	if err := c.waitForRecovery(ctx, results, targets, proofIdleTimeout); err != nil {
		return fmt.Errorf("восстановление после перезапуска: %w", err)
	}

	c.mu.Lock()
	c.proof.Stage = "verified"
	c.proof.Message = "Сохранность подтверждена на всех репликах после остановки всех узлов"
	c.log("Durability verified on all replicas after a full cluster restart")
	c.mu.Unlock()
	return nil
}

// In proxy mode, wait for leadership before issuing the single write.
func (c *cluster) writeProofKey(ctx context.Context, group *shard, key, value string) error {
	wait, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	write := func() error {
		call, cancel := context.WithTimeout(wait, time.Second)
		defer cancel()
		return c.write(call, key, value)
	}
	if c.writeClient != nil {
		if err := waitFor(wait, func() bool {
			c.mu.Lock()
			defer c.mu.Unlock()
			for _, r := range group.Replicas {
				if r.Ready && r.Leader {
					return true
				}
			}
			return false
		}); err != nil {
			return err
		}
		return write()
	}
	var writeErr error
	err := waitFor(wait, func() bool {
		writeErr = write()
		return writeErr == nil
	})
	if err != nil {
		return errors.Join(err, writeErr)
	}
	return nil
}

func waitFor(ctx context.Context, condition func() bool) error {
	for ctx.Err() == nil {
		if condition() {
			return nil
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return ctx.Err()
}

// GetOffset remains available while the engine replays its committed WAL.
// Health becomes SERVING only after that replay finishes.
func (c *cluster) recoveryProgress(ctx context.Context, targets map[string]uint64) []replicaProgress {
	var progress []replicaProgress
	for _, group := range c.shards {
		for _, r := range group.Replicas {
			progress = append(progress, replicaProgress{Shard: group.ID, Node: c.nodes[r.Node].Name, Target: targets[group.ID]})
		}
	}
	var calls sync.WaitGroup
	index := 0
	for _, group := range c.shards {
		for _, r := range group.Replicas {
			position := index
			index++
			calls.Go(func() {
				call, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
				defer cancel()
				offset, err := enginev1.NewEngineServiceClient(r.engine).GetOffset(call, &enginev1.GetOffsetRequest{})
				row := &progress[position]
				if err != nil {
					row.Code = status.Code(err).String()
					return
				}
				row.Applied = offset.GetOffset()
				ready, err := health.NewHealthClient(r.engine).Check(call, &health.HealthCheckRequest{})
				row.Ready = err == nil && ready.GetStatus() == health.HealthCheckResponse_SERVING && row.Applied >= row.Target
				row.Code = status.Code(err).String()
			})
		}
	}
	calls.Wait()
	return progress
}

func (c *cluster) waitForRecovery(ctx context.Context, expected []proofResult, targets map[string]uint64, idleTimeout time.Duration) error {
	var highest []uint64
	var wasReady, wasMatched []bool
	err := waitForActivity(ctx, idleTimeout, func() (bool, bool) {
		progress := c.recoveryProgress(ctx, targets)
		if highest == nil {
			highest = make([]uint64, len(progress))
			wasReady = make([]bool, len(progress))
			wasMatched = make([]bool, len(progress))
		}
		advanced := false
		readyCount := 0
		var applied, total uint64
		for i, row := range progress {
			boundary := row.Applied
			if row.Target > 0 {
				boundary = min(boundary, row.Target)
			}
			if boundary > highest[i] {
				highest[i] = boundary
				advanced = true
			}
			if row.Ready {
				readyCount++
				if !wasReady[i] {
					wasReady[i] = true
					advanced = true
				}
			}
			applied += boundary
			total += row.Target
		}
		current := make([]proofResult, len(expected))
		matched, position := 0, 0
		for i, result := range expected {
			call, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
			result.Readings = c.read(call, result.Key)
			cancel()
			for _, row := range result.Readings {
				if row.Code == "OK" && row.Value == result.Value {
					matched++
					if !wasMatched[position] {
						wasMatched[position] = true
						advanced = true
					}
				}
				position++
			}
			current[i] = result
		}
		message := fmt.Sprintf("Восстановление WAL: %.1f МБ применено, готово %d/%d реплик", float64(applied)/(1024*1024), readyCount, len(progress))
		if total > 0 {
			message = fmt.Sprintf("Восстановление WAL: %.1f / %.1f МБ, готово %d/%d реплик", float64(applied)/(1024*1024), float64(total)/(1024*1024), readyCount, len(progress))
		}
		if len(expected) > 0 {
			message += fmt.Sprintf(", контрольные ключи совпали на %d/%d репликах", matched, len(progress))
		}
		c.mu.Lock()
		c.proof.Recovery = progress
		c.proof.Message = message
		if len(expected) > 0 {
			c.proof.Results = current
		}
		c.mu.Unlock()
		done := readyCount == len(progress) && (len(expected) == 0 || matched == len(progress))
		return done, advanced
	})
	if err != nil {
		c.mu.Lock()
		detail := c.proof.Message
		c.mu.Unlock()
		return fmt.Errorf("%s: %w", detail, err)
	}
	return nil
}

// A long replay can outlive the inactivity limit as long as it keeps advancing.
func waitForActivity(ctx context.Context, idleTimeout time.Duration, condition func() (bool, bool)) error {
	lastProgress := time.Now()
	for ctx.Err() == nil {
		done, advanced := condition()
		if done {
			return nil
		}
		if advanced {
			lastProgress = time.Now()
		}
		if time.Since(lastProgress) >= idleTimeout {
			return fmt.Errorf("нет прогресса в течение %s: %w", idleTimeout, context.DeadlineExceeded)
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return ctx.Err()
}
