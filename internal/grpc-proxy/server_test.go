package grpcProxy

import (
	"context"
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

func notLeader(leaderID string) error {
	hinted, err := status.New(codes.Unavailable, "local repl is not the Raft leader").WithDetails(
		&replv1.LeaderHint{LeaderId: leaderID},
	)
	if err != nil {
		panic(err)
	}
	return hinted.Err()
}

func TestWriteRetriesOnLeaderAndRemembersIt(t *testing.T) {
	var followerWrites, leaderWrites int
	follower := &fakeKV{set: func(*kvv1.SetRequest) (*kvv1.SetResponse, error) {
		followerWrites++
		return nil, notLeader("node-2")
	}}
	leader := &fakeKV{set: func(*kvv1.SetRequest) (*kvv1.SetResponse, error) {
		leaderWrites++
		return &kvv1.SetResponse{}, nil
	}}
	shard := &Shard{
		replicas: []replica{
			{nodeID: "node-1", engine: follower},
			{nodeID: "node-2", engine: leader},
		},
	}
	shard.writer.Store(0)
	s := &server{shards: []*Shard{shard}, shardsCount: 1}

	_, err := s.Set(context.Background(), &kvv1.SetRequest{Key: []byte("key")})
	require.NoError(t, err)
	require.Equal(t, 1, followerWrites)
	require.Equal(t, 1, leaderWrites)
	require.Equal(t, int32(1), shard.writer.Load())

	_, err = s.Set(context.Background(), &kvv1.SetRequest{Key: []byte("key")})
	require.NoError(t, err)
	require.Equal(t, 1, followerWrites)
	require.Equal(t, 2, leaderWrites)
}

func TestWriteKeepsLeaderWhenNoLeaderIsKnown(t *testing.T) {
	followerWrites := 0
	follower := &fakeKV{set: func(*kvv1.SetRequest) (*kvv1.SetResponse, error) {
		followerWrites++
		return nil, status.Error(codes.Unavailable, "local repl is not the Raft leader")
	}}
	shard := &Shard{
		replicas: []replica{{nodeID: "node-1", engine: follower}},
	}
	shard.writer.Store(0)
	s := &server{shards: []*Shard{shard}, shardsCount: 1}

	_, err := s.Set(context.Background(), &kvv1.SetRequest{Key: []byte("key")})
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.Equal(t, 1, followerWrites)
	require.Equal(t, int32(0), shard.writer.Load())
}

func TestWriteDoesNotRetryItself(t *testing.T) {
	writes := 0
	follower := &fakeKV{set: func(*kvv1.SetRequest) (*kvv1.SetResponse, error) {
		writes++
		return nil, notLeader("node-1")
	}}
	shard := &Shard{
		replicas: []replica{{nodeID: "node-1", engine: follower}},
	}
	shard.writer.Store(0)
	s := &server{shards: []*Shard{shard}, shardsCount: 1}

	_, err := s.Set(context.Background(), &kvv1.SetRequest{Key: []byte("key")})
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.Equal(t, 1, writes)
}
