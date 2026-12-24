package grpcproxy

import (
	"context"
	"sync/atomic"
	"testing"

	kvv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/kv/v1"
	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeKV struct {
	kvv1.KVServiceClient
	set func(*kvv1.SetRequest) (*kvv1.SetResponse, error)
}

func (f *fakeKV) Set(_ context.Context, in *kvv1.SetRequest, _ ...grpc.CallOption) (*kvv1.SetResponse, error) {
	return f.set(in)
}

func TestReadPrefersCurrentLeaderOverReachableFollower(t *testing.T) {
	a, b := &fakeKV{}, &fakeKV{}
	sh := &shard{replicas: []replica{
		{engine: a, leader: new(atomic.Bool)},
		{engine: b, leader: new(atomic.Bool)},
	}}
	for _, index := range []int{1, 0} {
		sh.replicas[1-index].leader.Store(false)
		sh.replicas[index].leader.Store(true)
		got, err := read(sh, func(client kvv1.KVServiceClient) (kvv1.KVServiceClient, error) {
			return client, nil
		})
		require.NoError(t, err)
		require.Same(t, sh.replicas[index].engine, got)
	}

	got, err := read(sh, func(client kvv1.KVServiceClient) (kvv1.KVServiceClient, error) {
		if client == a {
			return nil, status.Error(codes.Unavailable, "leader stopped")
		}
		return client, nil
	})
	require.NoError(t, err)
	require.Same(t, b, got)
}

func notLeader(t *testing.T, leaderID string, rejectedBeforeAppend bool) error {
	t.Helper()
	hinted, err := status.New(codes.Unavailable, "local repl is not the Raft leader").WithDetails(
		&replv1.LeaderHint{LeaderId: leaderID, RejectedBeforeAppend: rejectedBeforeAppend},
	)
	require.NoError(t, err)
	return hinted.Err()
}

func TestWriteRetriesOnLeaderAndRemembersIt(t *testing.T) {
	var followerWrites, leaderWrites int
	follower := &fakeKV{set: func(*kvv1.SetRequest) (*kvv1.SetResponse, error) {
		followerWrites++
		return nil, notLeader(t, "node-2", true)
	}}
	leader := &fakeKV{set: func(*kvv1.SetRequest) (*kvv1.SetResponse, error) {
		leaderWrites++
		return &kvv1.SetResponse{}, nil
	}}
	state := &shard{
		replicas: []replica{
			{nodeID: "node-1", engine: follower},
			{nodeID: "node-2", engine: leader},
		},
	}
	state.writer.Store(-1)
	s := &server{shards: []*shard{state}}

	_, err := s.Set(context.Background(), &kvv1.SetRequest{Key: []byte("key")})
	require.NoError(t, err)
	require.Equal(t, 1, followerWrites)
	require.Equal(t, 1, leaderWrites)
	require.Equal(t, int32(1), state.writer.Load())

	_, err = s.Set(context.Background(), &kvv1.SetRequest{Key: []byte("key")})
	require.NoError(t, err)
	require.Equal(t, 1, followerWrites)
	require.Equal(t, 2, leaderWrites)
}

func TestWriteResumesDiscoveryAfterUncertainResult(t *testing.T) {
	for _, tt := range []struct {
		name string
		err  error
	}{
		{"unavailable", status.Error(codes.Unavailable, "connection closed")},
		{"deadline", status.Error(codes.DeadlineExceeded, "request timed out")},
		{"unmarked hint", notLeader(t, "node-2", false)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var oldWrites, newWrites int
			oldLeader := &fakeKV{set: func(*kvv1.SetRequest) (*kvv1.SetResponse, error) {
				oldWrites++
				return nil, tt.err
			}}
			newLeader := &fakeKV{set: func(*kvv1.SetRequest) (*kvv1.SetResponse, error) {
				newWrites++
				return &kvv1.SetResponse{}, nil
			}}
			state := &shard{replicas: []replica{
				{nodeID: "node-1", engine: oldLeader},
				{nodeID: "node-2", engine: newLeader},
			}}
			state.writer.Store(0)
			s := &server{shards: []*shard{state}}
			in := &kvv1.SetRequest{Key: []byte("key")}

			_, err := s.Set(context.Background(), in)
			require.ErrorIs(t, err, tt.err)
			require.Equal(t, 1, oldWrites)
			require.Zero(t, newWrites)
			require.Equal(t, int32(-1), state.writer.Load())

			_, err = s.Set(context.Background(), in)
			require.NoError(t, err)
			require.Equal(t, 1, oldWrites)
			require.Equal(t, 1, newWrites)
			require.Equal(t, int32(1), state.writer.Load())
		})
	}
}

func TestWriteDoesNotRetryItself(t *testing.T) {
	writes := 0
	follower := &fakeKV{set: func(*kvv1.SetRequest) (*kvv1.SetResponse, error) {
		writes++
		return nil, notLeader(t, "node-1", true)
	}}
	state := &shard{
		replicas: []replica{{nodeID: "node-1", engine: follower}},
	}
	state.writer.Store(0)
	s := &server{shards: []*shard{state}}

	_, err := s.Set(context.Background(), &kvv1.SetRequest{Key: []byte("key")})
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.Equal(t, 1, writes)
}

func TestFailedRedirectClearsCachedLeader(t *testing.T) {
	follower := &fakeKV{set: func(*kvv1.SetRequest) (*kvv1.SetResponse, error) {
		return nil, notLeader(t, "node-2", true)
	}}
	unavailable := status.Error(codes.Unavailable, "connection refused")
	offline := &fakeKV{set: func(*kvv1.SetRequest) (*kvv1.SetResponse, error) {
		return nil, unavailable
	}}
	newLeader := &fakeKV{set: func(*kvv1.SetRequest) (*kvv1.SetResponse, error) {
		return &kvv1.SetResponse{}, nil
	}}
	state := &shard{replicas: []replica{
		{nodeID: "node-1", engine: follower},
		{nodeID: "node-2", engine: offline},
		{nodeID: "node-3", engine: newLeader},
	}}
	state.writer.Store(0)
	s := &server{shards: []*shard{state}}
	in := &kvv1.SetRequest{Key: []byte("key")}

	_, err := s.Set(context.Background(), in)
	require.ErrorIs(t, err, unavailable)
	require.Equal(t, int32(-1), state.writer.Load())

	_, err = s.Set(context.Background(), in)
	require.NoError(t, err)
	require.Equal(t, int32(2), state.writer.Load())
}
