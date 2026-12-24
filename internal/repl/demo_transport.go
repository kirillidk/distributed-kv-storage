package repl

import (
	"context"
	"os"
	"strings"

	raftv1 "github.com/kirillidk/distributed-kv-storage/internal/repl/gen/go/repl/raft/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// The Docker demo supplies a path on the container's disposable filesystem.
// Check it on each RPC so existing peer connections obey the same fault.
type demoIsolation string

func (d demoIsolation) isolated() bool {
	if d == "" {
		return false
	}
	_, err := os.Stat(string(d))
	return err == nil
}

func (d demoIsolation) check(method string) error {
	if strings.HasPrefix(method, "/"+raftv1.RaftService_ServiceDesc.ServiceName+"/") && d.isolated() {
		return status.Error(codes.Unavailable, "Raft transport isolated for demo")
	}
	return nil
}

func (d demoIsolation) incoming(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if err := d.check(info.FullMethod); err != nil {
		return nil, err
	}
	return handler(ctx, req)
}

func (d demoIsolation) dial(address string) (*grpc.ClientConn, error) {
	return grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry(),
		grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			if err := d.check(method); err != nil {
				return err
			}
			return invoke(ctx, method, req, reply, conn, opts...)
		}))
}
