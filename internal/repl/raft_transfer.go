package repl

import (
	"context"
	"time"

	raftv1 "github.com/kirillidk/distributed-kv-storage/internal/repl/gen/go/repl/raft/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type raftAck struct {
	at                time.Time
	commitIndex       uint64
	matchIndex        uint64
	membershipVersion uint32
}

func (r *raftNode) quorumLocked(now time.Time) bool {
	return hasQuorum(r.configuration, func(id string) bool {
		if id == r.id {
			return true
		}
		ack := r.recentAcks[id]
		return ack.matchIndex >= r.configIndex && now.Sub(ack.at) < r.timing.electionMin
	})
}

func (r *raftNode) soloVoterLocked() bool {
	return hasQuorum(r.configuration, func(id string) bool { return id == r.id })
}

// Maintenance keeps a follower voting and replicating while its engine replays.
func (r *raftNode) beginMaintenance(term uint64, leaderID string) (uint64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.started || r.stopped || leaderID == "" || r.hard.Term != term || r.leaderID != leaderID ||
		(!r.soloVoterLocked() && r.role != follower) {
		return 0, status.Error(codes.Aborted, "Raft leadership changed before engine replacement")
	}
	r.maintenance = !r.soloVoterLocked()
	return r.commitOffset, nil
}

func (r *raftNode) finishMaintenance() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.maintenance {
		r.maintenance = false
		r.resetElectionLocked()
	}
}

func (r *raftNode) transferLeadership(ctx context.Context, successor string, term uint64) error {
	r.mu.Lock()
	peer := r.peers[successor]
	if peer == nil || !containsVoter(r.configuration, successor) || r.role != leader || r.hard.Term != term || r.transferring || !r.quorumLocked(time.Now()) {
		r.mu.Unlock()
		return status.Error(codes.Aborted, "leadership or quorum changed before transfer")
	}
	r.transferring = true
	last, lastTerm := r.wal.LastEntry()
	r.replicateSoonLocked()
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.hard.Term == term {
			r.transferring = false
		}
	}()

	ticker := time.NewTicker(r.timing.heartbeat)
	defer ticker.Stop()
	for {
		r.mu.Lock()
		valid := r.role == leader && r.hard.Term == term && !r.stopped &&
			containsVoter(r.configuration, successor) && r.quorumLocked(time.Now())
		ack := r.recentAcks[successor]
		matched := r.matchIndex[successor] >= last && ack.commitIndex >= r.hard.CommitIndex &&
			time.Since(ack.at) < r.timing.electionMin
		r.mu.Unlock()
		if !valid {
			return status.Error(codes.Aborted, "Raft leadership changed during transfer")
		}
		if matched {
			break
		}
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case <-ticker.C:
		}
	}
	_, err := peer.TimeoutNow(ctx, &raftv1.TimeoutNowRequest{
		ClusterId: r.clusterID, ShardId: r.shardID, LeaderId: r.id, Term: term,
		LastLogIndex: last, LastLogTerm: lastTerm,
	})
	if err != nil {
		return err
	}
	for {
		r.mu.Lock()
		steppedDown := r.hard.Term > term && r.leaderID != "" && r.leaderID != r.id
		changed := r.changed
		r.mu.Unlock()
		if steppedDown {
			return nil
		}
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case <-changed:
		}
	}
}

func (r *raftNode) TimeoutNow(ctx context.Context, in *raftv1.TimeoutNowRequest) (*raftv1.TimeoutNowResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.availableLocked(ctx); err != nil {
		return nil, err
	}
	if in == nil || !r.started || r.maintenance || r.role != follower || in.Term == 0 || r.hard.Term != in.Term ||
		r.leaderID != in.LeaderId || !containsVoter(r.configuration, in.LeaderId) || !containsVoter(r.configuration, r.id) {
		return nil, status.Error(codes.FailedPrecondition, "leadership transfer is stale or replica is unavailable")
	}
	last, term := r.wal.LastEntry()
	if last != in.LastLogIndex || term != in.LastLogTerm {
		return nil, status.Error(codes.FailedPrecondition, "leadership transfer requires a matching log")
	}
	r.campaignTerm = in.Term
	r.signalLocked()
	return &raftv1.TimeoutNowResponse{}, nil
}
