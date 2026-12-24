//go:build unix

package main

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	kvv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/kv/v1"
	"google.golang.org/grpc/status"
)

//go:embed web/*
var assets embed.FS

func (c *cluster) handler(host string) http.Handler {
	mux := http.NewServeMux()
	web, _ := fs.Sub(assets, "web")
	mux.Handle("GET /", http.FileServerFS(web))
	mux.HandleFunc("GET /api/state", func(w http.ResponseWriter, _ *http.Request) {
		c.mu.Lock()
		defer c.mu.Unlock()
		nodes := make([]nodeState, 0, len(c.nodes))
		for _, n := range c.nodes {
			nodes = append(nodes, n.nodeState)
		}
		jsonReply(w, map[string]any{"controller_pid": os.Getpid(), "project_id": c.projectID, "attached": c.power != nil, "nodes": nodes, "links": c.links, "shards": c.shards, "rate": c.rate, "max_rate": maxLoadRate, "events": c.events, "key_count": c.keyCount, "value_bytes": c.valueBytes, "busy": c.busy, "proof": c.proof, "direct_peers": c.directPeers, "final_demo": c.dashboardEnabled, "default_load_rate": finalLoadRate, "dashboard": c.demoView, "active_load": c.activeLoad})
	})
	mux.HandleFunc("GET /api/key", func(w http.ResponseWriter, r *http.Request) {
		key := r.URL.Query().Get("key")
		if key == "" {
			http.Error(w, "Введите ключ", 400)
			return
		}
		jsonReply(w, map[string]string{"shard": c.shardForKey(key).ID})
	})
	mux.HandleFunc("POST /api/action", func(w http.ResponseWriter, r *http.Request) {
		var a struct {
			Action string `json:"action"`
			Index  *int   `json:"index"`
			Rate   *int   `json:"rate"`
			Key    string `json:"key"`
			Value  string `json:"value"`
			Keys   *int   `json:"key_count"`
			Bytes  *int   `json:"value_bytes"`
		}
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&a); err != nil {
			http.Error(w, "Некорректный запрос", 400)
			return
		}
		timeout := 1500 * time.Millisecond
		if c.power != nil && (a.Action == "kill" || a.Action == "start" || a.Action == "isolate" || a.Action == "reconnect") {
			timeout = 15 * time.Second
		}
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		if a.Action == "read" || a.Action == "read-proxy" {
			if a.Key == "" {
				http.Error(w, "Введите ключ", 400)
				return
			}
			if a.Action == "read-proxy" {
				if c.power == nil {
					http.Error(w, "Чтение через Docker proxy недоступно", 409)
					return
				}
				response, err := c.writeClient.Get(ctx, &kvv1.GetRequest{Key: []byte(a.Key)})
				jsonReply(w, reading{Node: "proxy", Value: string(response.GetValue()), Code: status.Code(err).String()})
				return
			}
			rows, err := c.compare(ctx, a.Key)
			if err != nil {
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
				return
			}
			jsonReply(w, map[string]any{"shard": c.shardForKey(a.Key).ID, "readings": rows})
			return
		}
		c.controlMu.Lock()
		defer c.controlMu.Unlock()
		c.mu.Lock()
		busy, keys, size := c.busy, c.keyCount, c.valueBytes
		c.mu.Unlock()
		network := a.Action == "isolate" || a.Action == "reconnect"
		if c.directPeers && c.isolate == nil && network {
			http.Error(w, directPeersMessage, http.StatusConflict)
			return
		}
		if busy {
			http.Error(w, "Идёт проверка сохранности", http.StatusConflict)
			return
		}
		var err error
		switch a.Action {
		case "proof":
			if c.power != nil {
				http.Error(w, "Действие недоступно для Docker", 409)
				return
			}
			c.beginProof()
		case "restore":
			if c.power != nil {
				http.Error(w, "Запустите выбранную реплику", 409)
				return
			}
			err = c.restore()
		case "start", "kill", "isolate", "reconnect":
			c.mu.Lock()
			if a.Index == nil || *a.Index < 0 || *a.Index >= len(c.nodes) {
				c.mu.Unlock()
				http.Error(w, "Неизвестный узел", 400)
				return
			}
			n := c.nodes[*a.Index].nodeState
			c.mu.Unlock()
			if c.power != nil {
				if network {
					if !n.Running || !n.IsolationAvailable {
						http.Error(w, "Узел не готов к изоляции", http.StatusConflict)
						return
					}
					err = c.isolate(ctx, n.Name, a.Action == "isolate")
				} else {
					err = c.power(ctx, n.Name, a.Action == "start")
				}
				break
			}

			switch a.Action {
			case "start":
				err = c.start(*a.Index)
			case "kill":
				err = c.kill(*a.Index)
			default:
				err = c.setNetwork(*a.Index, a.Action == "reconnect")
			}
		case "load":
			if a.Rate == nil || *a.Rate < 0 || *a.Rate > maxLoadRate {
				http.Error(w, fmt.Sprintf("Укажите от 0 до %d запросов/с", maxLoadRate), 400)
				return
			}
			if a.Keys != nil {
				keys = *a.Keys
			}
			if a.Bytes != nil {
				size = *a.Bytes
			}
			if keys < 1 || keys > 10000 || size < 16 || size > 65536 {
				http.Error(w, "Ключей на шард: 1–10000, размер значения: 16–65536 байт", 400)
				return
			}
			c.configureLoad(*a.Rate, keys, size)
		case "write":
			if a.Key == "" {
				http.Error(w, "Введите ключ", 400)
				return
			}
			err = c.write(ctx, a.Key, a.Value)
		default:
			http.Error(w, "Неизвестная команда", 400)
			return
		}
		if err != nil {
			http.Error(w, status.Convert(err).Message(), http.StatusServiceUnavailable)
			return
		}
		jsonReply(w, map[string]bool{"ok": true})
	})
	guard := http.NewCrossOriginProtection().Handler(mux)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != host {
			http.Error(w, "Unknown demo host", http.StatusForbidden)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		guard.ServeHTTP(w, r)
	})
}

func jsonReply(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(value)
}

func binary(name string) (string, error) {
	exe, err := os.Executable()
	if err != nil {
		return "", err
	}
	if path, err := exec.LookPath(filepath.Join(filepath.Dir(exe), name)); err == nil {
		return path, nil
	}
	path, err := exec.LookPath(name)
	if err != nil {
		return "", fmt.Errorf("cannot find %s (build with make demo): %w", name, err)
	}
	return path, nil
}

func run(ctx context.Context, port int, manifestPath string, options clusterOptions, final *finalDemo) error {
	repl, err := binary("repl")
	if err != nil {
		return err
	}
	l, err := net.Listen("tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
	if err != nil {
		return err
	}
	defer l.Close()
	dir, err := os.MkdirTemp("", "kv-emulator-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	if final != nil {
		if err := final.configure(manifestPath, &options); err != nil {
			return err
		}
	}
	log.Printf("Preparing cluster from manifest %s", manifestPath)
	c, err := startCluster(ctx, dir, repl, manifestPath, options)
	if err != nil {
		return err
	}
	defer func() {
		c.close()
		if final != nil && final.stat != nil {
			final.stat.stop()
		}
	}()

	var proxyDone <-chan struct{}
	var proxy *demoProcess
	if final != nil {
		// Each snapshot is immutable for the lifetime of the demo.
		snapshot := c.nodes[0].manifest
		proxyArgs := []string{"--manifest", snapshot, "--listen", options.proxyAddress, "--column-manifest", c.columnPath}
		proxy, err = startDemoProcess("grpc-proxy", proxyArgs...)
		if err != nil {
			return err
		}
		defer proxy.stop()
		final.stat, err = startDemoProcess("clusterstat", "--manifest", snapshot, "--listen", final.statAddress)
		if err != nil {
			return err
		}
		proxyDone = proxy.done
		state, err := final.waitReady(ctx, c, proxy)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		c.dashboardEnabled = true
		c.workers.Go(func() { final.observe(c.ctx, c) })
		final.printReady(l.Addr().String(), state)
		fmt.Printf("\nkvctl --address %s\n\n", options.proxyAddress)
	}
	host := l.Addr().String()
	srv := &http.Server{Handler: c.handler(host), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second}
	log.Printf("Cluster demo at http://%s (manifest %s)", host, manifestPath)
	done := make(chan error, 1)
	go func() { done <- srv.Serve(l) }()
	var stopReason error
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
	case <-proxyDone:
		stopReason = proxy.exitError()
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdown); err != nil {
		_ = srv.Close()
		return errors.Join(stopReason, err)
	}
	if err := <-done; !errors.Is(err, http.ErrServerClosed) {
		return errors.Join(stopReason, err)
	}
	return stopReason
}

func main() {
	port := flag.Int("port", 8090, "local UI port")
	manifestPath := flag.String("manifest", "cmd/emulator/testdata/isolated.yaml", "local cluster YAML manifest")
	direct := flag.Bool("direct-peers", false, "use direct repl peer connections and disable network isolation")
	proxy := flag.String("proxy-address", "", "route demo writes through this gRPC proxy")
	finalMode := flag.Bool("final", false, "manage grpc-proxy and clusterstat for the final demo")
	seed := flag.Bool("seed-final", false, "write demo JSON and control keys through grpc-proxy")
	stat := flag.String("clusterstat-address", "127.0.0.1:8080", "clusterstat HTTP address for the final demo")
	startupTimeout := flag.Duration("startup-timeout", 45*time.Second, "time to wait for replicas and a quorum per shard")
	dataDir := flag.String("final-data-dir", ".demo-data/presentation", "directory for the final demo's rollout state and token")
	attachManifest := flag.String("attach-manifest", "", "attach the UI to an existing cluster without starting nodes")
	attachProxy := flag.String("attach-proxy-address", "", "proxy address for attached UI")
	flag.Parse()
	if *startupTimeout <= 0 {
		log.Fatal("--startup-timeout must be positive")
	}
	if *attachManifest != "" {
		if *attachProxy == "" {
			log.Fatal("--attach-proxy-address is required with --attach-manifest")
		}
		ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer cancel()
		if err := runAttached(ctx, *port, *attachManifest, *attachProxy, *stat); err != nil {
			log.Fatal(err)
		}
		return
	}
	options := clusterOptions{directPeers: *direct, proxyAddress: *proxy}
	var final *finalDemo
	if *finalMode {
		final = &finalDemo{startupTimeout: *startupTimeout, statAddress: *stat, dataDir: *dataDir}
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if *seed {
		if err := seedFinal(ctx, *proxy, *manifestPath); err != nil {
			log.Fatal(err)
		}
		return
	}
	if err := run(ctx, *port, *manifestPath, options, final); err != nil {
		log.Fatal(err)
	}
}
