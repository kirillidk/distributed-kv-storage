package main

import (
	"errors"
	"flag"
	"fmt"
	"log"
	"math"
	"net"
	"os"
	"runtime/debug"
	"strconv"

	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"github.com/kirillidk/distributed-kv-storage/api/sharding"
	kvengine "github.com/kirillidk/distributed-kv-storage/internal/kv-engine"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const bytesPerMiB = 1 << 20

type engineConfig struct {
	port        int
	host        string
	replAddr    string
	metricsAddr string
	compression string
	memoryLimit int64
}

func parseEngineConfig(args []string) (engineConfig, error) {
	var cfg engineConfig
	flags := flag.NewFlagSet("kv-engine", flag.ContinueOnError)
	flags.IntVar(&cfg.port, "port", 50052, "port number")
	flags.StringVar(&cfg.host, "host", "", "gRPC listen host (default: all interfaces)")
	flags.StringVar(&cfg.replAddr, "repl-addr", os.Getenv("REPL_CONNECT_ADDR"), "local repl address for durable proposals")
	flags.StringVar(&cfg.metricsAddr, "metrics-listen", ":2112", "metrics server address")
	flags.StringVar(&cfg.compression, "value-compression", string(kvengine.CompressionNone), "value storage mode: none or flate")
	flags.Func("memory-limit-mib", "soft Go memory limit in MiB (defaults to GOMEMLIMIT)", func(value string) error {
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil || n <= 0 || n > math.MaxInt64/bytesPerMiB {
			return fmt.Errorf("expected a positive integer MiB value no greater than %d", math.MaxInt64/bytesPerMiB)
		}
		cfg.memoryLimit = n * bytesPerMiB
		return nil
	})
	err := flags.Parse(args)
	return cfg, err
}

func (cfg engineConfig) createStorage() (kvengine.Storage, error) {
	storage, err := kvengine.CreateMemoryStorageWithCompression(kvengine.ValueCompression(cfg.compression))
	if err != nil {
		return nil, err
	}
	if cfg.memoryLimit != 0 {
		debug.SetMemoryLimit(cfg.memoryLimit)
	}
	return storage, nil
}

func main() {
	cfg, err := parseEngineConfig(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		os.Exit(2)
	}
	storage, err := cfg.createStorage()
	if err != nil {
		log.Fatal(err)
	}
	var proposer replv1.ReplServiceClient
	if cfg.replAddr != "" {
		conn, err := grpc.NewClient(cfg.replAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Fatal(err)
		}
		defer conn.Close()
		proposer = replv1.NewReplServiceClient(conn)
	}
	server, err := kvengine.CreateShardServer(storage, proposer, sharding.Assignment{
		ClusterID: os.Getenv("KV_CLUSTER_ID"),
		ShardID:   os.Getenv("KV_SHARD_ID"),
		Index:     shardSetting("KV_SHARD_INDEX", 0),
		Count:     shardSetting("KV_SHARD_COUNT", 1),
	})
	if err != nil {
		log.Fatal(err)
	}
	server.RunServerAt(net.JoinHostPort(cfg.host, strconv.Itoa(cfg.port)), cfg.metricsAddr)
}

func shardSetting(name string, fallback uint32) uint32 {
	value, ok := os.LookupEnv(name)
	if !ok {
		return fallback
	}
	n, err := strconv.ParseUint(value, 10, 32)
	if err != nil {
		log.Fatalf("invalid %s: %v", name, err)
	}
	return uint32(n)
}
