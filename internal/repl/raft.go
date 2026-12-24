package repl

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"os"
	"sync"
	"time"

	raftv1 "github.com/kirillidk/distributed-kv-storage/internal/repl/gen/go/repl/raft/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type raftRole string

const (
	follower  raftRole = "follower"
	candidate raftRole = "candidate"
	leader    raftRole = "leader"
)

type raftTiming struct {
	electionMin time.Duration
	electionMax time.Duration
	heartbeat   time.Duration
	rpcTimeout  time.Duration
}

var defaultRaftTiming = raftTiming{
	electionMin: 500 * time.Millisecond,
	electionMax: time.Second,
	heartbeat:   100 * time.Millisecond,
	rpcTimeout:  200 * time.Millisecond,
}

type raftStatus struct {
	CommittedConfig *raftv1.Configuration
	Role            raftRole
	Term            uint64
	VotedFor        string
	LeaderID        string
	CommitOffset    uint64
	HasQuorum       bool
}

// raftNode implements elections, log replication and quorum commit. All state transitions
// and WAL appends are serialized by mu; network calls never hold that lock.
// The transport can include replicas that have no vote in the local configuration.
type raftNode struct {
	raftv1.UnimplementedRaftServiceServer
	mu                   sync.Mutex
	id                   string
	clusterID            string
	shardID              string
	isolation            demoIsolation
	peers                map[string]raftv1.RaftServiceClient
	peerClosers          map[string]func() error
	peerAddresses        map[string]string
	join                 *joinOperation
	wal                  *WAL
	statePath            string
	hard                 raftHardState
	initialConfig        *raftv1.Configuration
	configuration        *raftv1.Configuration
	configIndex          uint64
	committedConfig      *raftv1.Configuration
	committedConfigIndex uint64
	role                 raftRole
	leaderID             string
	votes                map[string]bool
	timing               raftTiming
	electionDue          time.Time
	heartbeatDue         time.Time
	heartbeatBusy        map[string]bool
	nextIndex            map[string]uint64
	matchIndex           map[string]uint64
	recentAcks           map[string]raftAck
	maintenance          bool
	transferring         bool
	campaignTerm         uint64
	commitOffset         uint64
	changed              chan struct{}
	commitReady          chan struct{}
	wake                 chan struct{}
	workers              sync.WaitGroup
	started              bool
	stopped              bool
	fatalErr             error
	logger               *slog.Logger
	leaderReady          bool
	onLeaderReady        func(bool)
}

func newRaftNode(id string, peers map[string]raftv1.RaftServiceClient, wal *WAL, statePath string, timing raftTiming, logger *slog.Logger) (*raftNode, error) {
	voters := []string{id}
	for peerID := range peers {
		voters = append(voters, peerID)
	}
	return newRaftNodeWithVoters(id, peers, voters, wal, statePath, timing, logger)
}

// initialVoters comes from the deployed shard on first open. A joining node
// must explicitly pass that same roster, without its own learner ID.
func newRaftNodeWithVoters(id string, peers map[string]raftv1.RaftServiceClient, initialVoters []string, wal *WAL, statePath string, timing raftTiming, logger *slog.Logger) (*raftNode, error) {

	if !validVoterID(id) || wal == nil || statePath == "" {
		return nil, errors.New("Raft requires a node ID, WAL and state path")
	}
	if timing.electionMin <= 0 || timing.electionMax <= timing.electionMin ||
		timing.heartbeat <= 0 || timing.heartbeat >= timing.electionMin ||
		timing.rpcTimeout <= 0 || timing.rpcTimeout >= timing.electionMin {
		return nil, errors.New("invalid Raft timing")
	}
	peerCopy := make(map[string]raftv1.RaftServiceClient, len(peers))
	for peerID, client := range peers {
		if !validVoterID(peerID) || peerID == id || client == nil {
			return nil, errors.New("invalid Raft peer")
		}
		peerCopy[peerID] = client
	}
	hard, err := loadRaftState(statePath)
	_, lastTerm := wal.LastEntry()
	if errors.Is(err, os.ErrNotExist) && lastTerm == 0 {
		err = nil
	}
	if err != nil {
		return nil, fmt.Errorf("open Raft state: %w", err)
	}
	if hard.Term < lastTerm {
		return nil, errors.New("Raft state term is older than the WAL")
	}
	commitOffset, _, err := wal.EntryMeta(hard.CommitIndex)
	if err != nil {
		return nil, fmt.Errorf("committed Raft prefix is missing from WAL: %w", err)
	}
	if hard.VotedFor != "" && !validVoterID(hard.VotedFor) {
		return nil, errors.New("invalid persisted Raft vote")
	}
	initial, err := loadInitialConfiguration(wal, initialVoters)
	if err != nil {
		return nil, err
	}
	// Also sync a state left by a process that died between rename and the
	// directory fsync, before an unchanged vote can be acknowledged again.
	if err := saveRaftState(statePath, hard); err != nil {
		return nil, fmt.Errorf("sync initial Raft state: %w", err)
	}
	r := &raftNode{
		id: id, peers: peerCopy, wal: wal, statePath: statePath, hard: hard, initialConfig: initial,
		peerClosers: make(map[string]func() error), peerAddresses: make(map[string]string),
		role: follower, timing: timing, wake: make(chan struct{}, 1),
		heartbeatBusy: make(map[string]bool), logger: logger,
		commitOffset: commitOffset, changed: make(chan struct{}), commitReady: make(chan struct{}, 1),
	}
	if err := r.restoreMembership(); err != nil {
		return nil, err
	}
	r.resetElectionLocked()
	return r, nil
}

func (r *raftNode) status() raftStatus {
	r.mu.Lock()
	defer r.mu.Unlock()
	return raftStatus{CommittedConfig: r.committedConfig, Role: r.role, Term: r.hard.Term, VotedFor: r.hard.VotedFor, LeaderID: r.leaderID,
		CommitOffset: r.commitOffset, HasQuorum: r.hasLeaderQuorumLocked()}
}

func (r *raftNode) hasLeaderQuorumLocked() bool {
	return r.role == leader && !r.stopped && !r.transferring && r.quorumLocked(time.Now())
}

// An isolated leader retains its role until it learns of a higher term.
// Stop advertising it to the proxy once its majority acknowledgements expire.
func (r *raftNode) updateLeaderHealthLocked() {
	ready := r.hasLeaderQuorumLocked()
	if ready != r.leaderReady {
		r.leaderReady = ready
		if r.onLeaderReady != nil {
			r.onLeaderReady(ready)
		}
	}
}

func (r *raftNode) signalLocked() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

func (r *raftNode) resetElectionLocked() {
	r.electionDue = time.Now().Add(r.timing.electionMin + time.Duration(rand.Int64N(int64(r.timing.electionMax-r.timing.electionMin))))
	r.signalLocked()
}

func (r *raftNode) roleLocked(role raftRole, leaderID string) {
	if r.role != role || r.leaderID != leaderID {
		r.logger.Info("raft role changed", "role", role, "term", r.hard.Term, "leader_id", leaderID)
	}
	r.role, r.leaderID = role, leaderID
	if role != leader {
		r.transferring = false
	}
	r.notifyChangedLocked()
	r.updateLeaderHealthLocked()
	r.signalLocked()
}

func (r *raftNode) failLocked(err error) error {
	r.fatalErr = err
	r.stopped = true
	r.roleLocked(follower, "")
	return status.Error(codes.Unavailable, err.Error())
}

func (r *raftNode) persistLocked(state raftHardState) error {
	if state == r.hard {
		return nil
	}
	if err := saveRaftState(r.statePath, state); err != nil {
		return r.failLocked(fmt.Errorf("persist Raft state: %w", err))
	}
	r.hard = state
	return nil
}

func (r *raftNode) higherTermLocked(term uint64) error {
	if term <= r.hard.Term {
		return nil
	}
	if err := r.persistLocked(raftHardState{Term: term, CommitIndex: r.hard.CommitIndex}); err != nil {
		return err
	}
	r.roleLocked(follower, "")
	return nil
}

func (r *raftNode) RequestVote(ctx context.Context, in *raftv1.RequestVoteRequest) (*raftv1.RequestVoteResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.availableLocked(ctx); err != nil {
		return nil, err
	}
	if in == nil || in.Term == 0 || in.CandidateId == r.id || !containsVoter(r.configuration, in.CandidateId) ||
		in.LastLogTerm > in.Term || (in.LastLogIndex == 0 && in.LastLogTerm != 0) {
		return nil, status.Error(codes.InvalidArgument, "invalid vote request or unknown candidate")
	}
	if err := r.higherTermLocked(in.Term); err != nil {
		return nil, err
	}
	response := &raftv1.RequestVoteResponse{Term: r.hard.Term}
	if !containsVoter(r.configuration, r.id) || in.Term < r.hard.Term || (r.hard.VotedFor != "" && r.hard.VotedFor != in.CandidateId) {
		return response, nil
	}
	index, term := r.wal.LastEntry()
	if in.LastLogTerm < term || (in.LastLogTerm == term && in.LastLogIndex < index) {
		return response, nil
	}
	if err := r.persistLocked(raftHardState{Term: in.Term, VotedFor: in.CandidateId, CommitIndex: r.hard.CommitIndex}); err != nil {
		return nil, err
	}
	// Rejected votes, including stale-log candidates in a higher term, must not
	// postpone this node's own election indefinitely.
	r.resetElectionLocked()
	response.VoteGranted = true
	return response, nil
}

func (r *raftNode) AppendEntries(ctx context.Context, in *raftv1.AppendEntriesRequest) (*raftv1.AppendEntriesResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.availableLocked(ctx); err != nil {
		return nil, err
	}
	if err := r.validateAppendLocked(in); err != nil {
		return nil, err
	}
	response := &raftv1.AppendEntriesResponse{Term: r.hard.Term, MembershipVersion: membershipVersion}
	if in.Term < r.hard.Term {
		return response, nil
	}
	matches := r.wal.Matches(in.PrevLogIndex, in.PrevLogTerm)
	replace := len(in.Entries)
	if matches {
		var err error
		replace, err = r.planAppendLocked(in)
		if err != nil {
			return nil, err
		}
	}
	if err := r.higherTermLocked(in.Term); err != nil {
		return nil, err
	}
	response.Term = r.hard.Term
	r.roleLocked(follower, in.LeaderId)
	r.resetElectionLocked()
	if !matches {
		return response, nil
	}
	previous := r.configuration
	if err := r.receiveEntriesLocked(in, replace); err != nil {
		return nil, err
	}
	if configuration := r.configuration; !proto.Equal(previous, configuration) {
		r.workers.Go(func() { r.applyConfigurationTransport(configuration) })
	}
	response.Success = true
	return response, nil
}

func (r *raftNode) availableLocked(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}
	if r.stopped {
		return status.Error(codes.Unavailable, "Raft node is stopped")
	}
	return nil
}

func (r *raftNode) run(ctx context.Context) error {
	r.mu.Lock()
	if r.started || r.stopped {
		r.mu.Unlock()
		return errors.New("Raft node cannot be restarted in memory")
	}
	r.started = true
	r.resetElectionLocked()
	r.mu.Unlock()
	ctx, cancel := context.WithCancel(ctx)
	defer func() {
		cancel()
		r.mu.Lock()
		r.stopped = true
		r.roleLocked(follower, "")
		r.mu.Unlock()
		r.workers.Wait()
	}()
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
		case <-r.wake:
		}
		r.mu.Lock()
		if r.fatalErr != nil {
			err := r.fatalErr
			r.mu.Unlock()
			return err
		}
		if ctx.Err() != nil {
			r.mu.Unlock()
			return nil
		}
		canCampaign := !r.maintenance && containsVoter(r.configuration, r.id)
		if r.role != leader && canCampaign {
			campaign := r.campaignTerm != 0 && r.campaignTerm == r.hard.Term
			r.campaignTerm = 0
			if campaign || !time.Now().Before(r.electionDue) {
				r.startElectionLocked(ctx)
			}
		}
		due := r.electionDue
		if r.role == leader {
			if err := r.progressMembershipLocked(); err != nil {
				r.mu.Unlock()
				return err
			}
			if !time.Now().Before(r.heartbeatDue) {
				r.heartbeatsLocked(ctx)
			}
			due = r.heartbeatDue
		} else if !canCampaign {
			due = time.Now().Add(r.timing.electionMax)
		}
		timer.Reset(max(0, time.Until(due)))
		r.mu.Unlock()
	}
}

func (r *raftNode) startElectionLocked(ctx context.Context) {
	if !containsVoter(r.configuration, r.id) {
		return
	}
	if r.hard.Term == math.MaxUint64 {
		r.failLocked(errors.New("Raft term exhausted"))
		return
	}
	if err := r.persistLocked(raftHardState{Term: r.hard.Term + 1, VotedFor: r.id, CommitIndex: r.hard.CommitIndex}); err != nil {
		return
	}
	r.roleLocked(candidate, "")
	r.resetElectionLocked()
	r.votes = map[string]bool{r.id: true}
	if r.hasMajorityLocked() {
		r.becomeLeaderLocked()
		return
	}
	index, term := r.wal.LastEntry()
	request := &raftv1.RequestVoteRequest{
		ClusterId: r.clusterID, ShardId: r.shardID, Term: r.hard.Term,
		CandidateId: r.id, LastLogIndex: index, LastLogTerm: term,
	}
	for id, peer := range r.peers {
		if !containsVoter(r.configuration, id) {
			continue
		}
		r.workers.Add(1)
		go func() {
			defer r.workers.Done()
			rpcCtx, cancel := context.WithTimeout(ctx, r.timing.rpcTimeout)
			defer cancel()
			response, err := peer.RequestVote(rpcCtx, request)
			if err != nil || response == nil {
				return
			}
			r.mu.Lock()
			defer r.mu.Unlock()
			if r.stopped || !containsVoter(r.configuration, id) {
				return
			}
			// A higher term matters even in a delayed reply to an old election.
			if response.Term > r.hard.Term {
				if err := r.higherTermLocked(response.Term); err == nil {
					r.resetElectionLocked()
				}
				return
			}
			if r.role != candidate || r.hard.Term != request.Term || response.Term != request.Term || !response.VoteGranted {
				return
			}
			r.votes[id] = true
			if r.hasMajorityLocked() {
				r.becomeLeaderLocked()
			}
		}()
	}
}

func (r *raftNode) hasMajorityLocked() bool {
	return hasQuorum(r.configuration, func(id string) bool { return r.votes[id] })
}

func (r *raftNode) becomeLeaderLocked() {
	last, _ := r.wal.LastEntry()
	r.nextIndex = make(map[string]uint64, len(r.peers))
	r.matchIndex = make(map[string]uint64, len(r.peers))
	r.recentAcks = make(map[string]raftAck, len(r.peers))
	for id := range r.peers {
		r.nextIndex[id] = last + 1
	}
	r.roleLocked(leader, r.id)
	r.heartbeatDue = time.Time{} // Send the first heartbeat immediately.
}
