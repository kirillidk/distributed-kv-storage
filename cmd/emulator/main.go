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
		nodes := make([]nodeState, 0, nodeCount)
		for _, n := range c.nodes {
			nodes = append(nodes, n.nodeState)
		}
		jsonReply(w, map[string]any{"nodes": nodes, "links": c.links, "history": c.metrics.history, "rate": c.rate, "events": c.events})
	})
	mux.HandleFunc("POST /api/action", func(w http.ResponseWriter, r *http.Request) {
		var a struct {
			Action string `json:"action"`
			Index  *int   `json:"index"`
			Rate   *int   `json:"rate"`
			Key    string `json:"key"`
			Value  string `json:"value"`
		}
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&a); err != nil {
			http.Error(w, "Некорректный запрос", 400)
			return
		}
		var err error
		ctx, cancel := context.WithTimeout(r.Context(), 1500*time.Millisecond)
		defer cancel()
		switch a.Action {
		case "start", "kill", "isolate", "reconnect":
			if a.Index == nil || *a.Index < 0 || *a.Index >= nodeCount {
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
			if a.Rate == nil || *a.Rate < 0 || *a.Rate > 50 {
				http.Error(w, "Укажите от 0 до 50 запросов/с", 400)
				return
			}
			c.setRate(*a.Rate)
		case "read", "write":
			if a.Key == "" {
				http.Error(w, "Введите ключ", 400)
				return
			}
			if a.Action == "read" {
				jsonReply(w, c.read(ctx, a.Key))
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

func run(ctx context.Context, port int) error {
	repl, err := binary("repl")
	if err != nil {
		return err
	}
	engine, err := binary("kv-engine")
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
	c, err := newCluster(dir, repl, engine)
	if err != nil {
		return err
	}
	defer c.close()
	host := l.Addr().String()
	srv := &http.Server{Handler: c.handler(host), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second}
	log.Printf("KV Lab: http://%s", host)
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
	flag.Parse()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, *port); err != nil {
		log.Fatal(err)
	}
}
