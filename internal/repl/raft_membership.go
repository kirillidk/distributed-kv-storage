package repl

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	raftv1 "github.com/kirillidk/distributed-kv-storage/internal/repl/gen/go/repl/raft/v1"
	"google.golang.org/grpc/codes"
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

// proposeJoint durably appends the transition on the current leader. The
// caller must first register new transports and check their catch-up. The
// final configuration is proposed by the Raft loop, even without KV writes.
func (r *raftNode) proposeJoint(ctx context.Context, voters []string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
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
	config := &raftv1.Configuration{Version: membershipVersion, OldVoters: r.configuration.Voters, Voters: sortedVoters(voters)}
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
		final := &raftv1.Configuration{Version: membershipVersion, Voters: r.configuration.Voters}
		return r.appendControlLocked(entryConfiguration, final)
	}
	// A new leader cannot commit inherited entries by counting replicas in
	// their old term. A no-op establishes a current-term boundary on idle shards.
	if _, term := r.wal.LastEntry(); term < r.hard.Term {
		return r.appendControlLocked(entryNoop, nil)
	}
	return nil
}
