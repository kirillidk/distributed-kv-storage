package repl

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"net"
	"os"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	raftv1 "github.com/kirillidk/distributed-kv-storage/internal/repl/gen/go/repl/raft/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	membershipVersion    = 1
	maxConfigurationSize = 16 * 1024
	entryData            = raftv1.LogEntryKind_LOG_ENTRY_KIND_UNSPECIFIED
	entryConfiguration   = raftv1.LogEntryKind_LOG_ENTRY_KIND_CONFIGURATION
	entryNoop            = raftv1.LogEntryKind_LOG_ENTRY_KIND_NOOP
)

func validVoterID(id string) bool {
	return strings.TrimSpace(id) != "" && !strings.ContainsRune(id, 0) && utf8.ValidString(id)
}

func validateConfiguration(config *raftv1.Configuration) error {
	if config == nil || config.Version != membershipVersion || len(config.ProtoReflect().GetUnknown()) != 0 {
		return errors.New("unsupported Raft configuration version or fields")
	}
	if len(config.Voters) == 0 || proto.Size(config) > maxConfigurationSize {
		return errors.New("Raft configuration is empty or too large")
	}
	for _, voters := range [][]string{config.OldVoters, config.Voters} {
		seen := make(map[string]bool, len(voters))
		for _, id := range voters {
			if !validVoterID(id) || seen[id] {
				return fmt.Errorf("invalid or duplicate Raft voter %q", id)
			}
			seen[id] = true
		}
	}
	seenAddresses := make(map[string]bool, len(config.PeerAddresses))
	for _, peer := range config.PeerAddresses {
		if !validVoterID(peer.GetNodeId()) || !slices.Contains(config.Voters, peer.GetNodeId()) || seenAddresses[peer.GetNodeId()] {
			return errors.New("invalid or duplicate Raft peer address")
		}
		if _, _, err := net.SplitHostPort(peer.GetReplAddress()); err != nil {
			return fmt.Errorf("invalid Raft peer address %q", peer.GetReplAddress())
		}
		seenAddresses[peer.GetNodeId()] = true
	}
	return nil
}

func decodeConfiguration(body []byte) (*raftv1.Configuration, error) {
	config := &raftv1.Configuration{}
	if err := proto.Unmarshal(body, config); err != nil {
		return nil, err
	}
	if err := validateConfiguration(config); err != nil {
		return nil, err
	}
	return config, nil
}

func containsVoter(config *raftv1.Configuration, id string) bool {
	return slices.Contains(config.Voters, id) || slices.Contains(config.OldVoters, id)
}

// Both vote sets use the same voter IDs as keys. A shared voter contributes
// once to each majority, regardless of how many times it acknowledged.
func hasQuorum(config *raftv1.Configuration, confirmed func(string) bool) bool {
	majority := func(voters []string) bool {
		votes := 0
		for _, id := range voters {
			if confirmed(id) {
				votes++
			}
		}
		return votes > len(voters)/2
	}
	return majority(config.Voters) && (len(config.OldVoters) == 0 || majority(config.OldVoters))
}

func includesVoters(set, subset []string) bool {
	for _, id := range subset {
		if !slices.Contains(set, id) {
			return false
		}
	}
	return true
}

func sameVoters(a, b []string) bool {
	// The configuration validator requires distinct IDs in each set.
	return len(a) == len(b) && includesVoters(a, b)
}

func validateTransition(current, next *raftv1.Configuration) error {
	if len(current.OldVoters) == 0 {
		if !sameVoters(next.OldVoters, current.Voters) ||
			len(next.Voters) <= len(current.Voters) || !includesVoters(next.Voters, current.Voters) {
			return errors.New("joint configuration must extend the current voter set")
		}
	} else if len(next.OldVoters) != 0 || !sameVoters(next.Voters, current.Voters) {
		return errors.New("final configuration must match the joint target")
	}
	return nil
}

func sortedVoters(voters []string) []string {
	ordered := slices.Clone(voters)
	slices.Sort(ordered)
	return ordered
}

// The bootstrap roster is independent of the transport after first open.
// replicaRuntime binds the WAL to its node and shard before opening Raft.
func loadInitialConfiguration(wal *WAL, voters []string) (*raftv1.Configuration, error) {
	path := wal.file.Name() + ".membership"
	data, err := os.ReadFile(path)
	if err == nil {
		if len(data) < 8 || len(data) > maxConfigurationSize+8 || string(data[:4]) != "RCF1" ||
			crc32.ChecksumIEEE(data[:len(data)-4]) != binary.BigEndian.Uint32(data[len(data)-4:]) {
			return nil, errors.New("invalid initial Raft membership or checksum")
		}
		config, err := decodeConfiguration(data[4 : len(data)-4])
		if err != nil {
			return nil, err
		}
		if len(config.OldVoters) != 0 {
			return nil, errors.New("initial Raft membership must be stable")
		}
		return config, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	last, _ := wal.LastEntry()
	if _, config := wal.configurationAt(last); config != nil {
		return nil, errors.New("Raft WAL contains configuration records but initial membership is missing")
	}
	config := &raftv1.Configuration{Version: membershipVersion, Voters: sortedVoters(voters)}
	if err := validateConfiguration(config); err != nil {
		return nil, err
	}
	body, err := proto.Marshal(config)
	if err != nil {
		return nil, err
	}
	data = append([]byte("RCF1"), body...)
	data = binary.BigEndian.AppendUint32(data, crc32.ChecksumIEEE(data))
	if err := writeStateFile(path, data); err != nil {
		return nil, fmt.Errorf("persist initial Raft membership: %w", err)
	}
	return config, nil
}

func (r *raftNode) restoreMembership() error {
	last, _ := r.wal.LastEntry()
	// Read only the configuration entries, walking backward through the WAL's
	// in-memory index. Check transitions in log order.
	var history []*raftv1.Configuration
	for index, config := r.wal.configurationAt(last); config != nil; index, config = r.wal.configurationAt(index - 1) {
		history = append(history, config)
	}
	current := r.initialConfig
	for i := len(history) - 1; i >= 0; i-- {
		if err := validateTransition(current, history[i]); err != nil {
			return fmt.Errorf("restore Raft membership: %w", err)
		}
		current = history[i]
	}
	r.refreshMembershipLocked()
	return nil
}

func (r *raftNode) configurationAt(index uint64) (uint64, *raftv1.Configuration) {
	at, config := r.wal.configurationAt(index)
	if config == nil {
		config = r.initialConfig
	}
	return at, config
}

func (r *raftNode) refreshMembershipLocked() {
	last, _ := r.wal.LastEntry()
	r.configIndex, r.configuration = r.configurationAt(last)
	r.committedConfigIndex, r.committedConfig = r.configurationAt(r.hard.CommitIndex)
}

func (r *raftNode) knownVotersLocked(config *raftv1.Configuration) bool {
	for _, voters := range [][]string{config.OldVoters, config.Voters} {
		for _, id := range voters {
			if id != r.id && r.peers[id] == nil && !containsVoter(r.configuration, id) && !containsVoter(r.initialConfig, id) {
				return false
			}
		}
	}
	return true
}

// addLearner attaches a durable transport without changing membership. The
// node takes ownership on success. Voting follows the local Raft log.
func (r *raftNode) addLearner(id string, client raftv1.RaftServiceClient, closeFn func() error) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.addLearnerLocked(id, client, closeFn)
}

func (r *raftNode) addLearnerLocked(id string, client raftv1.RaftServiceClient, closeFn func() error) error {
	if r.stopped || !validVoterID(id) || id == r.id || client == nil {
		return errors.New("invalid learner")
	}
	if r.peers[id] != nil {
		return errors.New("peer already registered")
	}
	r.peers[id] = client
	if closeFn != nil {
		r.peerClosers[id] = closeFn
	}
	if r.nextIndex == nil {
		r.nextIndex = make(map[string]uint64)
		r.matchIndex = make(map[string]uint64)
		r.recentAcks = make(map[string]raftAck)
	}
	// A fresh learner has no prefix. Avoid one failed probe per existing entry.
	r.nextIndex[id] = 1
	if containsVoter(r.configuration, id) {
		last, _ := r.wal.LastEntry()
		r.nextIndex[id] = last + 1
	}
	r.matchIndex[id] = 0
	r.replicateSoonLocked()
	return nil
}

func (r *raftNode) setPeerAddress(id, address string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if id != "" && address != "" {
		r.peerAddresses[id] = address
	}
}

func (r *raftNode) applyConfigurationTransport(config *raftv1.Configuration) {
	if config == nil {
		return
	}
	r.mu.Lock()
	for _, peer := range config.PeerAddresses {
		if peer.GetNodeId() != "" && peer.GetReplAddress() != "" {
			r.peerAddresses[peer.GetNodeId()] = peer.GetReplAddress()
		}
	}
	addresses := make(map[string]string, len(r.peerAddresses))
	for id, address := range r.peerAddresses {
		if id != r.id && r.peers[id] == nil && containsVoter(config, id) {
			addresses[id] = address
		}
	}
	r.mu.Unlock()
	for id, address := range addresses {
		conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
		if err != nil {
			continue
		}
		if err := r.addLearner(id, raftv1.NewRaftServiceClient(conn), conn.Close); err != nil {
			_ = conn.Close()
		}
	}
}

func (r *raftNode) peerConfigurationLocked(voters []string) []*raftv1.PeerAddress {
	result := make([]*raftv1.PeerAddress, 0, len(voters))
	for _, id := range voters {
		if address := r.peerAddresses[id]; address != "" {
			result = append(result, &raftv1.PeerAddress{NodeId: id, ReplAddress: address})
		}
	}
	return result
}

func (r *raftNode) closeDynamicPeers() error {
	r.mu.Lock()
	closers := make([]func() error, 0, len(r.peerClosers))
	for id, closeFn := range r.peerClosers {
		closers = append(closers, closeFn)
		delete(r.peerClosers, id)
	}
	r.mu.Unlock()
	var err error
	for _, closeFn := range closers {
		err = errors.Join(err, closeFn())
	}
	return err
}

func (r *raftNode) isVoter() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return containsVoter(r.configuration, r.id)
}

// Capture admission and the replay boundary together. During joint consensus
// only the old voters may serve clients, even if final is already appended.
func (r *raftNode) recoveryBoundary() (index, offset uint64, admitted bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	voters := r.committedConfig.Voters
	if len(r.committedConfig.OldVoters) != 0 {
		voters = r.committedConfig.OldVoters
	}
	return r.hard.CommitIndex, r.commitOffset, slices.Contains(voters, r.id)
}

// proposeJoint durably appends the transition on the current leader. The
// caller must first register new transports and check their catch-up. The
// final configuration is proposed by the Raft loop, even without KV writes.
func (r *raftNode) proposeJoint(ctx context.Context, voters []string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.proposeJointLocked(ctx, voters)
}

func (r *raftNode) proposeJointLocked(ctx context.Context, voters []string) error {
	if err := r.availableLocked(ctx); err != nil {
		return err
	}
	if r.role != leader || r.transferring || !r.quorumLocked(time.Now()) {
		return status.Error(codes.FailedPrecondition, "membership change requires a leader with quorum")
	}
	if sameVoters(voters, r.configuration.Voters) {
		// Validate even an apparent retry, including duplicate input IDs.
		return statusForConfiguration(&raftv1.Configuration{Version: membershipVersion, Voters: voters})
	}
	if len(r.configuration.OldVoters) != 0 || r.configIndex != r.committedConfigIndex {
		return status.Error(codes.FailedPrecondition, "another membership change is in progress")
	}
	newVoters := sortedVoters(voters)
	config := &raftv1.Configuration{Version: membershipVersion, OldVoters: r.configuration.Voters, Voters: newVoters,
		PeerAddresses: r.peerConfigurationLocked(newVoters)}
	if err := statusForConfiguration(config); err != nil {
		return err
	}
	if err := validateTransition(r.configuration, config); err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	now := time.Now()
	for _, id := range config.Voters {
		if id == r.id {
			continue
		}
		ack := r.recentAcks[id]
		if r.peers[id] == nil || ack.membershipVersion != membershipVersion ||
			now.Sub(ack.at) >= r.timing.electionMin {
			return status.Errorf(codes.FailedPrecondition, "voter %q has not confirmed Raft membership protocol v%d", id, membershipVersion)
		}
	}
	return r.appendControlLocked(entryConfiguration, config)
}

func statusForConfiguration(config *raftv1.Configuration) error {
	if err := validateConfiguration(config); err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	return nil
}

func (r *raftNode) appendControlLocked(kind raftv1.LogEntryKind, config *raftv1.Configuration) error {
	if _, err := r.wal.appendRaft(&raftv1.LogEntry{Term: r.hard.Term, Kind: kind, Configuration: config}); err != nil {
		return r.failLocked(fmt.Errorf("append Raft control record: %w", err))
	}
	r.refreshMembershipLocked()
	r.replicateSoonLocked()
	return r.advanceCommitLocked()
}

func (r *raftNode) progressMembershipLocked() error {
	if r.transferring || r.configIndex == 0 {
		return nil
	}
	if r.configIndex <= r.hard.CommitIndex {
		if len(r.configuration.OldVoters) == 0 {
			return nil
		}
		final := &raftv1.Configuration{Version: membershipVersion, Voters: r.configuration.Voters,
			PeerAddresses: r.peerConfigurationLocked(r.configuration.Voters)}
		return r.appendControlLocked(entryConfiguration, final)
	}
	// A new leader cannot commit inherited entries by counting replicas in
	// their old term. A no-op establishes a current-term boundary on idle shards.
	if _, term := r.wal.LastEntry(); term < r.hard.Term {
		return r.appendControlLocked(entryNoop, nil)
	}
	return nil
}
