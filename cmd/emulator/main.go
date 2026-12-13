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
		jsonReply(w, map[string]any{"nodes": nodes, "links": c.links, "shards": c.shards, "rate": c.rate, "max_rate": maxLoadRate, "events": c.events, "key_count": c.keyCount, "value_bytes": c.valueBytes, "busy": c.busy, "proof": c.proof})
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
		ctx, cancel := context.WithTimeout(r.Context(), 1500*time.Millisecond)
		defer cancel()
		if a.Action == "read" {
			if a.Key == "" {
				http.Error(w, "Введите ключ", 400)
				return
			}
			jsonReply(w, map[string]any{"shard": c.shardForKey(a.Key).ID, "readings": c.read(ctx, a.Key)})
			return
		}
		c.controlMu.Lock()
		defer c.controlMu.Unlock()
		c.mu.Lock()
		busy, keys, size := c.busy, c.keyCount, c.valueBytes
		c.mu.Unlock()
		if busy {
			http.Error(w, "Идёт проверка сохранности", http.StatusConflict)
			return
		}
		var err error
		switch a.Action {
		case "proof":
			c.beginProof()
		case "restore":
			err = c.restore()
		case "start", "kill", "isolate", "reconnect":
			if a.Index == nil || *a.Index < 0 || *a.Index >= len(c.nodes) {
				http.Error(w, "Неизвестный узел", 400)
				return
			}
			switch a.Action {
			case "start":
				err = c.start(*a.Index)
			case "kill":
				err = c.kill(*a.Index)
			default:
				c.setNetwork(*a.Index, a.Action == "reconnect")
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

func run(ctx context.Context, port int, manifestPath string) error {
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
	log.Printf("Preparing cluster from manifest %s", manifestPath)
	c, err := newCluster(dir, repl, manifestPath)
	if err != nil {
		return err
	}
	defer c.close()
	host := l.Addr().String()
	srv := &http.Server{Handler: c.handler(host), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second}
	log.Printf("Cluster demo at http://%s (manifest %s)", host, manifestPath)
	done := make(chan error, 1)
	go func() { done <- srv.Serve(l) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdown); err != nil {
			return err
		}
		err := <-done
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

func main() {
	port := flag.Int("port", 8090, "local UI port")
	manifestPath := flag.String("manifest", "examples/demo.yaml", "local cluster YAML manifest")
	flag.Parse()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, *port, *manifestPath); err != nil {
		log.Fatal(err)
	}
}
