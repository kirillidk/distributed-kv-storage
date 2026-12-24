package main

import (
	"bytes"
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	kvv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/kv/v1"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestOfflineCommands(t *testing.T) {
	root := filepath.Join(t.TempDir(), "unused")
	t.Setenv("KVCTL_HOME", root)
	t.Setenv("PATH", "")
	path := "../../internal/deploy/testdata/compose.yaml"
	for _, args := range [][]string{{"--help"}, {"manifest", "--help"}, {"up", "--help"}, {"apply", "--help"}, {"down", "--help"}, {"demo", "--help"}, {"cluster", "destroy", "demo", "--help"}, {"manifest", "validate", "-f", path}, {"manifest", "expand", "-f", path}, {"cluster", "render", "-f", path}} {
		var out, diag bytes.Buffer
		require.NoError(t, run(t.Context(), args, nil, &out, &diag), "%v", args)
		require.NotEmpty(t, out.String())
		require.Empty(t, diag.String())
	}
	_, err := os.Stat(root)
	require.True(t, os.IsNotExist(err))
}

func TestInvalidFlagsBeforeConnections(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"--address", "x", "set", "key", "only"}, "usage: set"},
		{[]string{"--cluster", "missing", "decr", "key", "lost"}, "invalid delta"},
		{[]string{"--cluster", "missing"}, "use -i"},
		{[]string{"--cluster", "missing", "--timeout", "0s", "get", "key"}, "timeout must be positive"},
		{[]string{"--interactive", "--address", "127.0.0.1:9000", "get", "key"}, "cannot be combined"},
		{[]string{"up", "--local", "-f", "missing"}, "flag provided but not defined"},
		{[]string{"down"}, "usage: kvctl down ID"},
		{[]string{"cluster", "destroy", "demo"}, "requires --yes"},
		{[]string{"apply", "-f", "missing", "--batch-size", "17"}, "flag provided but not defined"},
		{[]string{"cluster", "status"}, "usage: kvctl cluster status ID"},
	} {
		var out bytes.Buffer
		require.ErrorContains(t, run(t.Context(), tc.args, nil, &out, io.Discard), tc.want)
		require.Empty(t, out.String())
	}
}

func TestOneShotValuesAndMutationError(t *testing.T) {
	var calls atomic.Int64
	server := &fakeKVServer{}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	service := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		calls.Add(1)
		return handler(ctx, req)
	}))
	kvv1.RegisterKVServiceServer(service, server)
	go func() { _ = service.Serve(listener) }()
	t.Cleanup(service.Stop)
	base := []string{"--address", listener.Addr().String()}
	for _, value := range []string{"", "two  spaces", "literal \"quoted\"", "\"unterminated"} {
		var out bytes.Buffer
		require.NoError(t, run(t.Context(), append(base, "set", "one key", value, "0"), nil, &out, io.Discard))
		require.Equal(t, "OK\n", out.String())
		server.mu.Lock()
		require.Equal(t, "one key", string(server.lastSet.GetKey()))
		require.Equal(t, value, string(server.lastSet.GetValue()))
		server.mu.Unlock()
	}
	server.mu.Lock()
	server.setErr = status.Error(codes.Unavailable, "unknown result")
	server.mu.Unlock()
	var out bytes.Buffer
	err = run(t.Context(), append(base, "set", "one key", "value", "0"), nil, &out, io.Discard)
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.Empty(t, out.String())
	require.EqualValues(t, 5, calls.Load())
	command, err := parseKV([]string{"decr", "k", "-42"})
	require.NoError(t, err)
	require.EqualValues(t, -42, command.delta)
}

func TestRemovedDeploymentAliases(t *testing.T) {
	root := filepath.Join(t.TempDir(), "unused")
	t.Setenv("KVCTL_HOME", root)
	t.Setenv("PATH", "")
	for _, args := range [][]string{
		{"cluster", "up", "-f", "missing"},
		{"cluster", "down", "demo"},
		{"manifest", "apply", "--direct", "-f", "missing"},
	} {
		require.Error(t, run(t.Context(), args, nil, io.Discard, io.Discard))
	}
	_, err := os.Stat(root)
	require.ErrorIs(t, err, os.ErrNotExist)
}
