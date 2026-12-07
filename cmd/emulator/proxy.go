//go:build unix

package main

import (
	"io"
	"net"
	"sync"
	"time"
)

// Each source's manifest advertises a different proxy for each remote peer.
// Local engine traffic and the control plane use the real addresses.
type peerProxy struct {
	net.Listener
	target  string
	mu      sync.Mutex
	blocked bool
	active  map[net.Conn]net.Conn
	workers sync.WaitGroup
}

func newProxy(target string) (*peerProxy, error) {
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	p := &peerProxy{Listener: l, target: target, active: make(map[net.Conn]net.Conn)}
	p.workers.Go(func() {
		for {
			src, err := l.Accept()
			if err != nil {
				return
			}
			p.mu.Lock()
			if p.blocked {
				src.Close()
			} else {
				p.active[src] = nil
				p.workers.Go(func() { p.forward(src) })
			}
			p.mu.Unlock()
		}
	})
	return p, nil
}

func (p *peerProxy) forward(src net.Conn) {
	defer src.Close()
	dst, err := net.DialTimeout("tcp4", p.target, 300*time.Millisecond)
	p.mu.Lock()
	_, active := p.active[src]
	if err != nil || !active {
		delete(p.active, src)
		p.mu.Unlock()
		if dst != nil {
			dst.Close()
		}
		return
	}
	p.active[src] = dst
	p.mu.Unlock()

	defer func() {
		p.mu.Lock()
		delete(p.active, src)
		p.mu.Unlock()
	}()
	done := make(chan struct{})
	go func() {
		io.Copy(dst, src)
		dst.Close()
		close(done)
	}()
	io.Copy(src, dst)
	src.Close()
	<-done
}

func (p *peerProxy) setBlocked(blocked bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.blocked = blocked
	if blocked {
		for src, dst := range p.active {
			src.Close()
			if dst != nil {
				dst.Close()
			}
			delete(p.active, src)
		}
	}
}

func (p *peerProxy) shutdown() {
	p.Listener.Close()
	p.setBlocked(true)
	p.workers.Wait()
}
