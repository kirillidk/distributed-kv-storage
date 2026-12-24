package repl

import (
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"
	"time"

	raftv1 "github.com/kirillidk/distributed-kv-storage/internal/repl/gen/go/repl/raft/v1"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var baseVoters = []string{"n1", "n2", "n3"}
var addedVoters = []string{"n1", "n2", "n3", "n4"}

func jointEntry(term uint64) *raftv1.LogEntry {
	return &raftv1.LogEntry{Term: term, Kind: entryConfiguration, Configuration: &raftv1.Configuration{
		Version: membershipVersion, OldVoters: baseVoters, Voters: addedVoters,
	}}
}

func finalEntry(term uint64) *raftv1.LogEntry {
	return &raftv1.LogEntry{Term: term, Kind: entryConfiguration, Configuration: &raftv1.Configuration{
		Version: membershipVersion, Voters: addedVoters,
	}}
}

func testMembershipRaft(t *testing.T) *raftNode {
	t.Helper()
	r := testRaft(t)
	r.peers["n4"] = raftClientStub{}
	return r
}

func restartMembershipRaft(t *testing.T, r *raftNode) *raftNode {
	t.Helper()
	path := r.wal.file.Name()
	require.NoError(t, r.wal.Close())
	w := openTestWAL(t, path)
	// The new placement may already include D. The saved bootstrap roster wins.
	restored, err := newRaftNode(r.id, r.peers, w, r.statePath, r.timing, testLogger())
	require.NoError(t, err)
	return restored
}

func appendMembership(t *testing.T, r *raftNode, term, prev, commit uint64, entries ...*raftv1.LogEntry) {
	t.Helper()
	_, prevTerm, err := r.wal.EntryMeta(prev)
	require.NoError(t, err)
	response, err := r.AppendEntries(t.Context(), &raftv1.AppendEntriesRequest{
		Term: term, LeaderId: "n2", PrevLogIndex: prev, PrevLogTerm: prevTerm, Entries: entries, LeaderCommit: commit,
	})
	require.NoError(t, err)
	require.True(t, response.Success)
}

func TestMembershipReplay(t *testing.T) {
	r := testMembershipRaft(t)
	appendMembership(t, r, 1, 0, 4,
		&raftv1.LogEntry{Term: 1, Payload: []byte("first")},
		jointEntry(1), finalEntry(1),
		&raftv1.LogEntry{Term: 1, Payload: []byte("second!")},
		&raftv1.LogEntry{Term: 1, Payload: []byte("uncommitted")},
	)
	r = restartMembershipRaft(t, r)
	require.Equal(t, uint64(4), r.hard.CommitIndex)
	for i, want := range []uint64{5, 5, 5, 12} {
		offset, term, err := r.wal.EntryMeta(uint64(i + 1))
		require.NoError(t, err)
		require.Equal(t, uint64(1), term)
		require.Equal(t, want, offset)
	}
	for offset, index := range map[uint64]uint64{0: 0, 5: 1, 12: 4} {
		actual, err := r.wal.IndexAtOffset(offset)
		require.NoError(t, err)
		require.Equal(t, index, actual)
	}
	for _, start := range []uint64{0, 5} {
		engine := &recordingEngine{offset: start}
		s := &proposalServer{wal: r.wal, raft: r, engine: engine}
		require.NoError(t, s.recover(t.Context()))
		var offsets []uint64
		for _, call := range engine.applyCalls {
			offsets = append(offsets, call.Offset)
		}
		if start == 0 {
			require.Equal(t, []uint64{5, 12}, offsets)
			require.Equal(t, "first", string(engine.applyCalls[0].Payload))
		} else {
			require.Equal(t, []uint64{12}, offsets)
		}
		require.Equal(t, "second!", string(engine.applyCalls[len(engine.applyCalls)-1].Payload))
		require.Equal(t, uint64(4), s.appliedIndex)
		_, err := s.applyThrough(t.Context(), 5)
		require.ErrorContains(t, err, "committed 4")
	}
	engine := &recordingEngine{result: []byte("first result")}
	s := &proposalServer{wal: r.wal, raft: r, engine: engine}
	result, err := s.applyThrough(t.Context(), 3) // Data followed by joint and final.
	require.NoError(t, err)
	require.Equal(t, engine.result, result)
	require.Len(t, engine.applyCalls, 1)
	require.Equal(t, uint64(5), s.appliedOffset)
}

func TestMembershipOnlyWALReplaysAtZero(t *testing.T) {
	r := testMembershipRaft(t)
	appendMembership(t, r, 1, 0, 2, jointEntry(1), finalEntry(1))
	r = restartMembershipRaft(t, r)
	index, err := r.wal.IndexAtOffset(0)
	require.NoError(t, err)
	require.Zero(t, index)
	require.Zero(t, r.wal.LastOffset())
	for i := uint64(1); i <= 2; i++ {
		entry, err := r.wal.ReadEntry(i)
		require.NoError(t, err)
		require.Zero(t, entry.Offset)
		require.Empty(t, entry.Payload)
	}
	engine := &recordingEngine{}
	s := &proposalServer{wal: r.wal, raft: r, engine: engine}
	require.NoError(t, s.recover(t.Context()))
	require.Equal(t, uint64(2), s.appliedIndex)
	require.Empty(t, engine.applyCalls)
	require.NoError(t, r.wal.Replay(0, func(uint64, []byte) error {
		return errors.New("control record reached the engine")
	}))
}

func TestMembershipQuorum(t *testing.T) {
	a := &raftv1.Configuration{Voters: []string{"a", "b", "c"}}
	joint := jointEntry(1).Configuration
	stable := finalEntry(1).Configuration
	partial := &raftv1.Configuration{OldVoters: []string{"a", "b", "c"}, Voters: []string{"b", "d", "e"}}
	for _, tc := range []struct {
		name   string
		config *raftv1.Configuration
		votes  []string
		quorum bool
	}{
		{"one node", &raftv1.Configuration{Voters: []string{"a"}}, []string{"a"}, true},
		{"odd duplicate and learner", a, []string{"a", "a", "d"}, false},
		{"odd majority", a, []string{"a", "c"}, true},
		{"joint old only", joint, []string{"n1", "n2"}, false},
		{"joint shared votes", joint, []string{"n1", "n2", "n4"}, true},
		{"final two votes", stable, []string{"n1", "n4"}, false},
		{"final three votes", stable, []string{"n1", "n3", "n4"}, true},
		{"partial old majority only", partial, []string{"a", "b"}, false},
		{"partial new majority only", partial, []string{"b", "d", "e"}, false},
		{"partial both majorities", partial, []string{"a", "b", "d"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			confirmed := make(map[string]bool)
			for _, id := range tc.votes {
				confirmed[id] = true
			}
			require.Equal(t, tc.quorum, hasQuorum(tc.config, func(id string) bool { return confirmed[id] }))
		})
	}
}

func TestMembershipRestartsAndConflictingTail(t *testing.T) {
	r := testMembershipRaft(t)
	appendMembership(t, r, 1, 0, 1, &raftv1.LogEntry{Term: 1, Payload: []byte("first")}, jointEntry(1))
	check := func(local, committed, commit uint64) {
		t.Helper()
		r = restartMembershipRaft(t, r)
		require.Equal(t, baseVoters, r.initialConfig.Voters)
		require.Equal(t, local, r.configIndex)
		require.Equal(t, committed, r.committedConfigIndex)
		require.Equal(t, commit, r.hard.CommitIndex)
		require.Equal(t, uint64(5), r.commitOffset)
		entry, err := r.wal.ReadEntry(1)
		require.NoError(t, err)
		require.Equal(t, "first", string(entry.Payload))
	}
	check(2, 0, 1)
	require.True(t, containsVoter(r.configuration, "n4"))
	require.False(t, containsVoter(r.committedConfig, "n4"))

	appendMembership(t, r, 2, 1, 1, &raftv1.LogEntry{Term: 2, Payload: []byte("discardable")})
	check(0, 0, 1)
	require.False(t, containsVoter(r.configuration, "n4"))
	require.Equal(t, uint64(2), r.hard.Term)

	appendMembership(t, r, 3, 1, 2, jointEntry(3))
	check(2, 2, 2)
	appendMembership(t, r, 3, 2, 2, finalEntry(3))
	check(3, 2, 2)
	require.Empty(t, r.configuration.OldVoters)
	require.NotEmpty(t, r.committedConfig.OldVoters)
	appendMembership(t, r, 4, 2, 2, &raftv1.LogEntry{Term: 4, Payload: []byte("replacement")})
	check(2, 2, 2)
	require.NotEmpty(t, r.configuration.OldVoters)

	appendMembership(t, r, 5, 2, 3, finalEntry(5))
	check(3, 3, 3)
	_, err := r.AppendEntries(t.Context(), &raftv1.AppendEntriesRequest{
		Term: 6, LeaderId: "n2", PrevLogIndex: 1, PrevLogTerm: 1,
		Entries: []*raftv1.LogEntry{{Term: 6, Payload: []byte("overwrite committed joint")}},
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Equal(t, uint64(5), r.hard.Term)
	check(3, 3, 3)
}

func TestAppendEntriesRejectsInvalidMembershipBatch(t *testing.T) {
	r := testMembershipRaft(t)
	appendMembership(t, r, 1, 0, 0, &raftv1.LogEntry{Term: 1, Payload: []byte("preserve this tail")})
	before, err := os.ReadFile(r.wal.file.Name())
	require.NoError(t, err)
	unknown := jointEntry(2)
	unknown.Configuration.Voters = append([]string{"unknown"}, addedVoters...)
	duplicate := jointEntry(2)
	duplicate.Configuration.Voters = []string{"n1", "n1", "n2", "n3"}
	future := jointEntry(2)
	future.Configuration.Version++
	wrongOld := jointEntry(2)
	wrongOld.Configuration.OldVoters = []string{"n1", "n2"}
	for name, entries := range map[string][]*raftv1.LogEntry{
		"unknown voter":                    {unknown},
		"duplicates":                       {duplicate},
		"future version":                   {future},
		"wrong old set":                    {wrongOld},
		"final without joint":              {finalEntry(2)},
		"final before joint commit":        {jointEntry(2), finalEntry(2)},
		"unknown entry kind":               {{Term: 2, Kind: 99}},
		"mixed control and engine payload": {{Term: 2, Kind: entryNoop, Payload: []byte("x")}},
	} {
		t.Run(name, func(t *testing.T) {
			batch := append([]*raftv1.LogEntry{{Term: 2, Payload: []byte("would replace tail")}}, entries...)
			_, err := r.AppendEntries(t.Context(), &raftv1.AppendEntriesRequest{
				Term: 2, LeaderId: "n2", Entries: batch,
			})
			require.Error(t, err)
			actual, err := os.ReadFile(r.wal.file.Name())
			require.NoError(t, err)
			require.Equal(t, before, actual)
			require.Equal(t, uint64(1), r.hard.Term)
			require.Zero(t, r.configIndex)
		})
	}
}

func TestLearnerDoesNotVoteBeforeJoint(t *testing.T) {
	r := testMembershipRaft(t)
	_, err := r.RequestVote(t.Context(), &raftv1.RequestVoteRequest{Term: 9, CandidateId: "n4"})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = r.AppendEntries(t.Context(), &raftv1.AppendEntriesRequest{Term: 9, LeaderId: "n4"})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	require.Zero(t, r.hard.Term)
	leadInTerm(t, r, 1)
	now := time.Now()
	r.recentAcks["n4"] = raftAck{at: now, membershipVersion: membershipVersion}
	require.False(t, r.quorumLocked(now))
	require.Error(t, r.transferLeadership(t.Context(), "n4", 1))
	r.recentAcks["n2"] = raftAck{at: now, membershipVersion: membershipVersion}
	require.True(t, r.quorumLocked(now))
	require.ErrorContains(t, r.proposeJoint(t.Context(), addedVoters), "n3")
	require.Zero(t, r.configIndex)

	// The learner also cannot grant a vote or start a campaign itself.
	wal := openTestWAL(t, filepath.Join(t.TempDir(), "learner"))
	d, err := newRaftNodeWithVoters("n4", r.peersWithout("n4"), baseVoters, wal, wal.file.Name()+".state", r.timing, testLogger())
	require.NoError(t, err)
	vote, err := d.RequestVote(t.Context(), &raftv1.RequestVoteRequest{Term: 1, CandidateId: "n1"})
	require.NoError(t, err)
	require.False(t, vote.VoteGranted)
	d.startElectionLocked(t.Context())
	require.Equal(t, follower, d.role)
	require.Equal(t, uint64(1), d.hard.Term)
}

func (r *raftNode) peersWithout(id string) map[string]raftv1.RaftServiceClient {
	peers := map[string]raftv1.RaftServiceClient{r.id: raftClientStub{}}
	for other, client := range r.peers {
		if other != id {
			peers[other] = client
		}
	}
	return peers
}

func TestMembershipProgressWithoutClientWrites(t *testing.T) {
	r := testMembershipRaft(t)
	followers := make(map[string]*raftNode)
	for _, id := range addedVoters[1:] {
		w := openTestWAL(t, filepath.Join(t.TempDir(), "wal"))
		node, err := newRaftNodeWithVoters(id, r.peersWithout(id), baseVoters, w, w.file.Name()+".state", r.timing, testLogger())
		require.NoError(t, err)
		followers[id] = node
		r.peers[id] = raftClientStub{append: node.AppendEntries}
	}
	leadInTerm(t, r, 1)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- r.run(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
	})
	require.Eventually(t, func() bool {
		return r.proposeJoint(t.Context(), addedVoters) == nil
	}, 3*time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool {
		for _, node := range followers {
			if index, _ := node.committed(); index != 2 {
				return false
			}
		}
		index, offset := r.committed()
		return index == 2 && offset == 0
	}, 3*time.Second, 10*time.Millisecond)
	require.NoError(t, r.proposeJoint(t.Context(), addedVoters))
	index, _ := r.wal.LastEntry()
	require.Equal(t, uint64(2), index)
}

func TestNewLeaderCommitsInheritedJointWithCurrentTermNoop(t *testing.T) {
	r := testMembershipRaft(t)
	appendMembership(t, r, 1, 0, 0, jointEntry(1))
	r = restartMembershipRaft(t, r)
	leadInTerm(t, r, 2)
	r.matchIndex["n2"], r.matchIndex["n4"] = 1, 1
	require.NoError(t, r.advanceCommitLocked())
	require.Zero(t, r.hard.CommitIndex)
	require.NoError(t, r.progressMembershipLocked())
	noop, err := r.wal.ReadEntry(2)
	require.NoError(t, err)
	require.Equal(t, entryNoop, noop.Kind)
	require.Equal(t, uint64(2), noop.Term)
	require.Zero(t, noop.Offset)
	require.Zero(t, r.hard.CommitIndex)
	r.matchIndex["n2"], r.matchIndex["n4"] = 2, 2
	require.NoError(t, r.advanceCommitLocked())
	require.Equal(t, uint64(2), r.hard.CommitIndex)
	require.NoError(t, r.progressMembershipLocked())
	entry, err := r.wal.ReadEntry(3)
	require.NoError(t, err)
	require.True(t, proto.Equal(finalEntry(2).Configuration, entry.Configuration))
}

type failingSyncFile struct{ walFile }

func (f failingSyncFile) Sync() error { return errors.New("injected WAL fsync failure") }

func TestConfigurationWALFailureAndCorruption(t *testing.T) {
	r := testMembershipRaft(t)
	appendMembership(t, r, 1, 0, 1, &raftv1.LogEntry{Term: 1, Payload: []byte("first")})
	path := r.wal.file.Name()
	before, err := os.ReadFile(path)
	require.NoError(t, err)
	r.wal.file = failingSyncFile{r.wal.file}
	response, err := r.AppendEntries(t.Context(), &raftv1.AppendEntriesRequest{
		Term: 1, LeaderId: "n2", PrevLogIndex: 1, PrevLogTerm: 1, Entries: []*raftv1.LogEntry{jointEntry(1)},
	})
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.Nil(t, response)
	require.True(t, r.stopped)
	require.Zero(t, r.configIndex)
	actual, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, before, actual)

	r = restartMembershipRaft(t, r)
	appendMembership(t, r, 2, 1, 2, jointEntry(2))
	require.NoError(t, r.wal.Close())
	full, err := os.ReadFile(path)
	require.NoError(t, err)
	for _, mode := range []string{"incomplete", "checksum", "unknown kind"} {
		t.Run(mode, func(t *testing.T) {
			corrupt := append([]byte(nil), full...)
			switch mode {
			case "incomplete":
				corrupt = corrupt[:len(corrupt)-1]
			case "checksum":
				corrupt[len(corrupt)-5] ^= 1
			case "unknown kind":
				binary.BigEndian.PutUint32(corrupt[len(before)+24:], 99)
				checksum := crc32.ChecksumIEEE(corrupt[len(before) : len(corrupt)-4])
				binary.BigEndian.PutUint32(corrupt[len(corrupt)-4:], checksum)
			}
			require.NoError(t, os.WriteFile(path, corrupt, 0600))
			_, err := openWAL(path, 2)
			require.Error(t, err)
			actual, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, corrupt, actual)
		})
	}
	require.NoError(t, os.WriteFile(path, full[:len(full)-1], 0600))
	repaired, err := openWAL(path, 1)
	require.NoError(t, err)
	require.NoError(t, repaired.Close())
	actual, err = os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, before, actual)
}

func TestCatchupBatchSyncFailure(t *testing.T) {
	r := testMembershipRaft(t)
	appendMembership(t, r, 1, 0, 1, &raftv1.LogEntry{Term: 1, Payload: []byte("first")})
	before, err := os.ReadFile(r.wal.file.Name())
	require.NoError(t, err)
	r.wal.file = failingSyncFile{r.wal.file}
	reply, err := r.AppendEntries(t.Context(), &raftv1.AppendEntriesRequest{
		Term: 1, LeaderId: "n2", PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 3,
		Entries: []*raftv1.LogEntry{{Term: 1, Payload: []byte("two")}, {Term: 1, Payload: []byte("three")}},
	})
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.Nil(t, reply)
	require.Equal(t, uint64(1), r.hard.CommitIndex)
	require.Equal(t, uint64(1), r.wal.LastEntryIndex())
	after, err := os.ReadFile(r.wal.file.Name())
	require.NoError(t, err)
	require.Equal(t, before, after)
}
