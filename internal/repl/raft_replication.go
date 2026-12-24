package repl

import (
	"context"
	"fmt"
	"math"
	"slices"
	"time"

	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"github.com/kirillidk/distributed-kv-storage/api/replication"
	raftv1 "github.com/kirillidk/distributed-kv-storage/internal/repl/gen/go/repl/raft/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// AppendEntries needs room for the leader ID, terms and repeated entry framing
// in addition to a maximum-size engine command.
const maxRaftMessageSize = replication.MaxPayloadSize + 64*1024
const maxAppendEntries = 128

func (r *raftNode) validateAppendLocked(in *raftv1.AppendEntriesRequest) error {
	if in == nil || in.Term == 0 || in.LeaderId == r.id ||
		in.PrevLogTerm > in.Term || (in.PrevLogIndex == 0 && in.PrevLogTerm != 0) ||
		uint64(len(in.Entries)) > math.MaxUint64-in.PrevLogIndex {
		return status.Error(codes.InvalidArgument, "invalid AppendEntries")
	}
	if len(in.Entries) > maxAppendEntries || proto.Size(in) > maxRaftMessageSize {
		return status.Error(codes.ResourceExhausted, "AppendEntries is too large")
	}
	if claimed := in.LeaderConfiguration; claimed != nil {
		if err := statusForConfiguration(claimed); err != nil {
			return err
		}
		if !containsVoter(claimed, in.LeaderId) {
			return status.Error(codes.InvalidArgument, "leader is absent from its configuration")
		}
	}
	if !containsVoter(r.configuration, in.LeaderId) {
		claimed := in.LeaderConfiguration
		// A registered peer can be elected before every old follower has caught
		// up. Raft peers are trusted to report their election configuration.
		if claimed == nil || r.peers[in.LeaderId] == nil || !r.knownVotersLocked(claimed) ||
			!includesVoters(claimed.Voters, r.committedConfig.Voters) ||
			len(claimed.Voters) <= len(r.committedConfig.Voters) {
			return status.Error(codes.InvalidArgument, "AppendEntries is from an unknown leader")
		}
	}
	term := in.PrevLogTerm
	for _, entry := range in.Entries {
		if entry == nil || entry.Term < term || entry.Term > in.Term {
			return status.Error(codes.InvalidArgument, "invalid log entry term")
		}
		switch entry.Kind {
		case entryData:
			if len(entry.Payload) == 0 || entry.Configuration != nil {
				return status.Error(codes.InvalidArgument, "invalid data entry")
			}
			if len(entry.Payload) > replication.MaxPayloadSize {
				return status.Error(codes.ResourceExhausted, "log payload is too large")
			}
		case entryConfiguration:
			if len(entry.Payload) != 0 || entry.Term == 0 {
				return status.Error(codes.InvalidArgument, "invalid configuration entry")
			}
			if err := statusForConfiguration(entry.Configuration); err != nil {
				return err
			}
		case entryNoop:
			if len(entry.Payload) != 0 || entry.Configuration != nil || entry.Term == 0 {
				return status.Error(codes.InvalidArgument, "invalid no-op entry")
			}
		default:
			return status.Error(codes.InvalidArgument, "unknown log entry kind")
		}
		term = entry.Term
	}
	return nil
}

// Validate the entire suffix against its matched prefix before changing term,
// truncating, or appending. A duplicate batch preserves a longer local suffix.
func (r *raftNode) planAppendLocked(in *raftv1.AppendEntriesRequest) (int, error) {
	replace := len(in.Entries)
	offset, _, err := r.wal.EntryMeta(in.PrevLogIndex)
	if err != nil {
		return 0, err
	}
	configIndex, config := r.configurationAt(in.PrevLogIndex)
	committed := max(r.hard.CommitIndex, in.LeaderCommit)
	for i, entry := range in.Entries {
		index := in.PrevLogIndex + uint64(i) + 1
		if i < replace {
			if !r.wal.Matches(index, entry.Term) {
				if index <= r.hard.CommitIndex {
					return 0, status.Error(codes.FailedPrecondition, "cannot replace a committed log entry")
				}
				replace = i
			} else if !r.wal.controlMatches(index, entry) {
				return 0, status.Error(codes.FailedPrecondition, "matching index and term have different control records")
			}
		}
		if uint64(len(entry.Payload)) > math.MaxUint64-offset {
			return 0, status.Error(codes.InvalidArgument, "log data offset would overflow")
		}
		offset += uint64(len(entry.Payload))
		if entry.Kind == entryConfiguration {
			// A follower may receive joint and final together. LeaderCommit then
			// proves that the joint record was committed before final was proposed.
			if configIndex > committed || (i >= replace && !r.knownVotersLocked(entry.Configuration) && !configurationKnownByLeader(entry.Configuration, in.LeaderConfiguration)) {
				return 0, status.Error(codes.InvalidArgument, "previous configuration is uncommitted or a voter is unknown")
			}
			if err := validateTransition(config, entry.Configuration); err != nil {
				return 0, status.Error(codes.InvalidArgument, err.Error())
			}
			configIndex, config = index, entry.Configuration
		}
	}
	return replace, nil
}

func configurationKnownByLeader(config, leader *raftv1.Configuration) bool {
	if leader == nil {
		return false
	}
	known := make(map[string]bool, len(leader.OldVoters)+len(leader.Voters))
	for _, id := range leader.OldVoters {
		known[id] = true
	}
	for _, id := range leader.Voters {
		known[id] = true
	}
	for _, voters := range [][]string{config.OldVoters, config.Voters} {
		for _, id := range voters {
			if !known[id] {
				return false
			}
		}
	}
	return true
}

func (r *raftNode) receiveEntriesLocked(in *raftv1.AppendEntriesRequest, replace int) error {
	if replace < len(in.Entries) {
		prefix := in.PrevLogIndex + uint64(replace)
		if err := r.wal.TruncateAfter(prefix); err != nil {
			return r.failLocked(fmt.Errorf("truncate Raft WAL: %w", err))
		}
		r.refreshMembershipLocked()
		for pending := in.Entries[replace:]; len(pending) > 0; {
			entry := pending[0]
			if entry.Kind == entryData {
				end := 1
				for end < len(pending) && pending[end].Kind == entryData {
					end++
				}
				if end > 1 {
					if err := r.wal.appendDataBatch(pending[:end]); err != nil {
						return r.failLocked(fmt.Errorf("replicate Raft WAL batch: %w", err))
					}
					pending = pending[end:]
					continue
				}
			}
			pending = pending[1:]
			if entry.Kind == entryConfiguration {
				// A subsequent configuration proves its predecessor committed.
				// Persist that boundary before writing the dependent record so a
				// restart can safely lead and forward a partially committed batch.
				if err := r.commitLocked(r.configIndex); err != nil {
					return err
				}
			}
			if _, err := r.wal.appendRaft(entry); err != nil {
				return r.failLocked(fmt.Errorf("replicate Raft WAL: %w", err))
			}
			if entry.Kind == entryConfiguration {
				r.refreshMembershipLocked()
			}
		}
	}
	// Only this request's matching prefix is proven to belong to the leader.
	return r.commitLocked(min(in.LeaderCommit, in.PrevLogIndex+uint64(len(in.Entries))))
}

func (r *raftNode) notifyChangedLocked() {
	close(r.changed)
	r.changed = make(chan struct{})
}

func (r *raftNode) committed() (index, offset uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.hard.CommitIndex, r.commitOffset
}

func (r *raftNode) commitLocked(index uint64) error {
	if index <= r.hard.CommitIndex {
		return nil
	}
	offset, _, err := r.wal.EntryMeta(index)
	if err != nil {
		return r.failLocked(fmt.Errorf("commit Raft WAL: %w", err))
	}
	hard := r.hard
	hard.CommitIndex = index
	// Persist the boundary before publishing commands to Apply. Restart must
	// replay exactly the committed prefix, never the entire durable WAL.
	if err := r.persistLocked(hard); err != nil {
		return err
	}
	r.commitOffset = offset
	r.committedConfigIndex, r.committedConfig = r.configurationAt(index)
	r.notifyChangedLocked()
	select {
	case r.commitReady <- struct{}{}:
	default:
	}
	if r.role == leader {
		r.replicateSoonLocked()
	}
	return nil
}

func (r *raftNode) advanceCommitLocked() error {
	last, _ := r.wal.LastEntry() // Local appends are durable before being published.
	matches := []uint64{last}
	for id, index := range r.matchIndex {
		if containsVoter(r.configuration, id) && index > r.hard.CommitIndex {
			matches = append(matches, index)
		}
	}
	slices.Sort(matches)
	// Only current-term entries may advance commit by replica count.
	for _, index := range slices.Backward(slices.Compact(matches)) {
		if index <= r.hard.CommitIndex || !r.wal.Matches(index, r.hard.Term) {
			break
		}
		if hasQuorum(r.configuration, func(id string) bool {
			if id == r.id {
				return last >= index
			}
			return r.matchIndex[id] >= index
		}) {
			return r.commitLocked(index)
		}
	}
	return nil
}

func (r *raftNode) replicateSoonLocked() {
	r.heartbeatDue = time.Time{}
	r.signalLocked()
}

func (r *raftNode) appendRequestLocked(id string) (*raftv1.AppendEntriesRequest, error) {
	prev := r.nextIndex[id] - 1
	_, term, err := r.wal.EntryMeta(prev)
	if err != nil {
		return nil, err
	}
	request := &raftv1.AppendEntriesRequest{
		ClusterId: r.clusterID, ShardId: r.shardID,
		Term: r.hard.Term, LeaderId: r.id, PrevLogIndex: prev, PrevLogTerm: term,
		LeaderCommit: r.hard.CommitIndex,
	}
	request.LeaderConfiguration = r.configuration
	last, _ := r.wal.LastEntry()
	for index := prev + 1; index <= last && len(request.Entries) < maxAppendEntries; index++ {
		entry, err := r.wal.ReadEntry(index)
		if err != nil {
			return nil, err
		}
		if entry.Kind != entryData && r.recentAcks[id].membershipVersion != membershipVersion {
			break
		}
		request.Entries = append(request.Entries, &raftv1.LogEntry{
			Term: entry.Term, Payload: entry.Payload, Kind: entry.Kind, Configuration: entry.Configuration,
		})
		if proto.Size(request) > maxRaftMessageSize {
			request.Entries = request.Entries[:len(request.Entries)-1]
			if len(request.Entries) == 0 {
				return nil, fmt.Errorf("log entry %d exceeds AppendEntries limit", index)
			}
			break
		}
	}
	return request, nil
}

func (r *raftNode) heartbeatsLocked(ctx context.Context) {
	r.updateLeaderHealthLocked()
	r.heartbeatDue = time.Now().Add(r.timing.heartbeat)
	for id, peer := range r.peers {
		if r.heartbeatBusy[id] {
			continue
		}
		request, err := r.appendRequestLocked(id)
		if err != nil {
			r.failLocked(fmt.Errorf("read Raft WAL: %w", err))
			return
		}
		// One outstanding request per peer keeps replies ordered. This flag is
		// retained across elections; an old reply cannot clear a new RPC's slot.
		r.heartbeatBusy[id] = true
		r.workers.Add(1)
		go func() {
			defer r.workers.Done()
			rpcCtx, cancel := context.WithTimeout(ctx, r.timing.rpcTimeout)
			defer cancel()
			response, err := peer.AppendEntries(rpcCtx, request)
			r.mu.Lock()
			defer r.mu.Unlock()
			r.heartbeatBusy[id] = false
			if r.stopped || err != nil || response == nil {
				return
			}
			if response.Term > r.hard.Term {
				if containsVoter(r.configuration, id) {
					if err := r.higherTermLocked(response.Term); err == nil {
						r.resetElectionLocked()
					}
				}
				return
			}
			if r.role != leader || r.hard.Term != request.Term || response.Term != request.Term {
				return
			}
			ack := r.recentAcks[id]
			previousVersion := ack.membershipVersion
			ack.membershipVersion = response.MembershipVersion
			r.recentAcks[id] = ack
			if !response.Success {
				if r.nextIndex[id] > r.matchIndex[id]+1 {
					r.nextIndex[id]--
					r.replicateSoonLocked()
				}
				return
			}
			matched := request.PrevLogIndex + uint64(len(request.Entries))
			r.recentAcks[id] = raftAck{at: time.Now(), commitIndex: min(request.LeaderCommit, matched),
				matchIndex: matched, membershipVersion: response.MembershipVersion}
			if !r.leaderReady {
				r.updateLeaderHealthLocked()
			}
			r.matchIndex[id] = max(r.matchIndex[id], matched)
			r.nextIndex[id] = r.matchIndex[id] + 1
			if err := r.advanceCommitLocked(); err != nil {
				return
			}
			last, _ := r.wal.LastEntry()
			// Do not continuously send empty probes to an older binary.
			if request.LeaderCommit < r.hard.CommitIndex ||
				(r.nextIndex[id] <= last && (len(request.Entries) > 0 || previousVersion != response.MembershipVersion)) {
				r.replicateSoonLocked()
			}
		}()
	}
}

// appendProposal returns only after a current-term quorum commit. Waiting does
// not hold mu, so peer RPCs, elections and client cancellation remain live.
func (r *raftNode) appendProposal(ctx context.Context, payload []byte) (uint64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.availableLocked(ctx); err != nil {
		return 0, err
	}
	if r.role != leader || r.transferring {
		return 0, r.rejectBeforeAppendLocked("local repl cannot accept Raft proposals")
	}
	if len(payload) == 0 {
		return 0, status.Error(codes.InvalidArgument, "empty payload")
	}
	if len(payload) > replication.MaxPayloadSize {
		return 0, status.Error(codes.ResourceExhausted, "payload is too large")
	}
	offset, err := r.wal.AppendTerm(r.hard.Term, payload)
	if err != nil {
		return 0, r.failLocked(fmt.Errorf("append Raft WAL: %w", err))
	}
	index, term := r.wal.LastEntry()
	if err := r.advanceCommitLocked(); err != nil {
		return 0, err
	}
	r.replicateSoonLocked()
	for {
		if err := r.availableLocked(ctx); err != nil {
			return 0, err
		}
		if r.role != leader || r.hard.Term != term {
			return 0, status.Error(codes.Unavailable, "Raft leadership changed before proposal completed")
		}
		if r.hard.CommitIndex >= index {
			return offset, nil
		}
		changed := r.changed
		r.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-changed:
		}
		r.mu.Lock()
	}
}

func (r *raftNode) rejectBeforeAppendLocked(message string) error {
	rejected := status.New(codes.Unavailable, message)
	leaderID := r.leaderID
	if r.transferring {
		leaderID = ""
	}
	if hinted, err := rejected.WithDetails(&replv1.LeaderHint{LeaderId: leaderID, RejectedBeforeAppend: true}); err == nil {
		rejected = hinted
	}
	return rejected.Err()
}
