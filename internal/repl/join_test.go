package repl

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	raftv1 "github.com/kirillidk/distributed-kv-storage/internal/repl/gen/go/repl/raft/v1"
	"github.com/stretchr/testify/require"
)

func TestLearnerTransportAndThreeToFourTransition(t *testing.T) {
	r := testRaft(t)
	dir := filepath.Join(t.TempDir(), "d")
	require.NoError(t, os.MkdirAll(dir, 0700))
	dWal := openTestWAL(t, filepath.Join(dir, "wal"))
	d, err := newRaftNodeWithVoters("n4", map[string]raftv1.RaftServiceClient{
		"n1": raftClientStub{}, "n2": raftClientStub{}, "n3": raftClientStub{},
	}, []string{"n1", "n2", "n3"}, dWal, filepath.Join(dir, "state"), defaultRaftTiming, testLogger())
	require.NoError(t, err)
	_, _, admitted := d.recoveryBoundary()
	require.False(t, admitted)
	require.NoError(t, r.addLearner("n4", raftClientStub{append: d.AppendEntries}, nil))
	require.False(t, containsVoter(r.configuration, "n4"))

	leadInTerm(t, r, 1)
	r.peers["n2"] = raftClientStub{append: acceptMembershipAppend}
	r.peers["n3"] = raftClientStub{append: acceptMembershipAppend}
	_, err = r.wal.AppendTerm(1, []byte("before join"))
	require.NoError(t, err)
	replicateRound(r)
	require.GreaterOrEqual(t, r.matchIndex["n4"], uint64(1))
	require.Equal(t, uint64(1), d.wal.LastEntryIndex())

	require.NoError(t, r.proposeJoint(context.Background(), []string{"n1", "n2", "n3", "n4"}))
	replicateRound(r)
	require.Eventually(t, func() bool { return r.hard.CommitIndex >= r.configIndex && len(r.configuration.OldVoters) != 0 }, time.Second, 10*time.Millisecond)
	require.NoError(t, r.progressMembershipLocked())
	replicateRound(r)
	require.Eventually(t, func() bool { return len(r.configuration.OldVoters) == 0 && r.committedConfigIndex == r.configIndex }, time.Second, 10*time.Millisecond)
	require.True(t, containsVoter(r.committedConfig, "n4"))
	// D has appended final, but the leader has not yet announced its commit.
	_, _, admitted = d.recoveryBoundary()
	require.False(t, admitted)
	progress, err := d.joinStatus(t.Context(), "join", "n4", nil)
	require.NoError(t, err)
	require.Equal(t, replv1.JoinPhase_JOIN_PHASE_FINAL, progress.Phase)
	require.False(t, progress.Target.Ready)
	replicateRound(r)
	_, _, admitted = d.recoveryBoundary()
	require.True(t, admitted)
}

func acceptMembershipAppend(_ context.Context, in *raftv1.AppendEntriesRequest) (*raftv1.AppendEntriesResponse, error) {
	return &raftv1.AppendEntriesResponse{Term: in.Term, Success: true, MembershipVersion: membershipVersion}, nil
}

func (w *WAL) LastEntryIndex() uint64 {
	index, _ := w.LastEntry()
	return index
}
