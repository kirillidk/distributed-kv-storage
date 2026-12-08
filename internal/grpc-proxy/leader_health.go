package grpcproxy

import (
	"context"
	"sync/atomic"
	"time"

	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

func watchLeader(ctx context.Context, client healthpb.HealthClient, shardID string, serving *atomic.Bool) {
	request := &healthpb.HealthCheckRequest{Service: replv1.ReplService_ServiceDesc.ServiceName + "/" + shardID}
	for ctx.Err() == nil {
		stream, err := client.Watch(ctx, request, grpc.WaitForReady(true))
		for err == nil {
			var response *healthpb.HealthCheckResponse
			response, err = stream.Recv()
			serving.Store(response.GetStatus() == healthpb.HealthCheckResponse_SERVING)
		}
		serving.Store(false)
		if status.Code(err) == codes.Unimplemented {
			return
		}
		timer := time.NewTimer(250 * time.Millisecond)
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
		timer.Stop()
	}
}

func (sh *shard) observedLeader() int32 {
	result := int32(-1)
	for i, member := range sh.replicas {
		if member.leader != nil && member.leader.Load() {
			if result >= 0 {
				// A partition may temporarily leave several nodes claiming leadership.
				return -1
			}
			result = int32(i)
		}
	}
	return result
}
