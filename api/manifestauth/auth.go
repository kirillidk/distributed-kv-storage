// Package manifestauth defines the signed gRPC metadata for repl admin requests.
package manifestauth

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const TokenEnv = "REPL_MANIFEST_TOKEN"

const (
	manifestTimeHeader = "repl-manifest-time"
	manifestMACHeader  = "repl-manifest-signature"
	manifestClockSkew  = time.Minute
)

func manifestMAC(token, method, issuedAt string, request proto.Message) ([]byte, error) {
	payload, err := (proto.MarshalOptions{Deterministic: true}).Marshal(request)
	if err != nil {
		return nil, err
	}
	h := hmac.New(sha256.New, []byte(token))
	h.Write([]byte(method + "\n" + issuedAt + "\n"))
	h.Write(payload)
	return h.Sum(nil), nil
}

// Sign attaches the method, timestamp and protobuf request signature to an outgoing RPC.
func Sign(ctx context.Context, token, method string, request proto.Message) (context.Context, error) {
	issuedAt := strconv.FormatInt(time.Now().Unix(), 10)
	signature, err := manifestMAC(token, method, issuedAt, request)
	if err != nil {
		return nil, err
	}
	return metadata.AppendToOutgoingContext(ctx, manifestTimeHeader, issuedAt, manifestMACHeader, hex.EncodeToString(signature)), nil
}

// Verify checks the incoming RPC signature and the timestamp window.
func Verify(ctx context.Context, token, method string, request proto.Message) error {
	if token == "" {
		return status.Error(codes.FailedPrecondition, "manifest updates require REPL_MANIFEST_TOKEN on the repl")
	}
	timestamps := metadata.ValueFromIncomingContext(ctx, manifestTimeHeader)
	signatures := metadata.ValueFromIncomingContext(ctx, manifestMACHeader)
	if len(timestamps) != 1 || len(signatures) != 1 {
		return status.Error(codes.Unauthenticated, "manifest request signature required")
	}
	stamp, err := strconv.ParseInt(timestamps[0], 10, 64)
	if err != nil {
		return status.Error(codes.Unauthenticated, "invalid manifest request timestamp")
	}
	age := time.Since(time.Unix(stamp, 0))
	if age < -manifestClockSkew || age > manifestClockSkew {
		return status.Error(codes.Unauthenticated, "manifest request timestamp is outside the accepted window")
	}
	got, err := hex.DecodeString(signatures[0])
	want, encodeErr := manifestMAC(token, method, timestamps[0], request)
	if err != nil || encodeErr != nil || !hmac.Equal(got, want) {
		return status.Error(codes.Unauthenticated, "invalid manifest request signature")
	}
	return nil
}
