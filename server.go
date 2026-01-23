//go:build linux
// +build linux

package net

import (
	"context"
	"errors"
	"log"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// Server manages the lifecycle of connections
type Server struct {
	listener       Listener
	handler        func(Conn)
	wg             sync.WaitGroup
	ctx            context.Context
	cancel         context.CancelFunc
	activeConns    int64
	maxConns       int64
	shutdownSignal chan struct{}
	logger         *log.Logger
	ready          chan struct{}
}

// NewServer creates a new server with the given listener and handler
func NewServer(listener Listener, handler func(Conn), maxConns int) *Server {
	ctx, cancel := context.WithCancel(context.Background())

	logger := log.New(os.Stdout, "[net] ", log.LstdFlags)

	return &Server{
		listener:       listener,
		handler:        handler,
		ctx:            ctx,
		cancel:         cancel,
		maxConns:       int64(maxConns),
		shutdownSignal: make(chan struct{}),
		logger:         logger,
		ready:          make(chan struct{}),
	}
}

// Serve starts accepting connections
func (s *Server) Serve() error {
	s.logger.Printf("Server listening on %s", s.listener.Addr())
    close(s.ready) // Signal that the server is ready

	for {
		select {
		case <-s.ctx.Done():
			return nil
		default:
		}

		// Check connection limit
		if s.maxConns > 0 && atomic.LoadInt64(&s.activeConns) >= s.maxConns {
			s.logger.Printf("Max connections reached (%d), waiting...", s.maxConns)
			time.Sleep(100 * time.Millisecond)
			continue
		}

		conn, err := s.listener.Accept()
		if err != nil {
			if s.ctx.Err() != nil {
				return nil
			}
			s.logger.Printf("Accept error: %v", err)
			continue
		}

		atomic.AddInt64(&s.activeConns, 1)
		s.wg.Add(1)

		go s.handleConnection(conn)
	}
	
}

func (s *Server) Ready() <-chan struct{} {
    return s.ready
}

func (s *Server) handleConnection(conn Conn) {
    defer func() {
        conn.Close()
        atomic.AddInt64(&s.activeConns, -1)
        s.wg.Done()
    }()

    // Run handler with context awareness
    done := make(chan struct{})
    go func() {
        s.handler(conn)
        close(done)
    }()

    select {
    case <-done:
        // Normal completion
    case <-s.ctx.Done():
		select {
		case <-done:
		case <-time.After(1 * time.Second):
			s.logger.Printf("Handler exceeded shutdown grace period, closing")
			conn.Close()
		}
        
        // Wait for handler to exit (with timeout)
        /* select {
        case <-done:
            s.logger.Printf("Handler exited after connection close")
        case <-time.After(1 * time.Second):
            s.logger.Printf("Handler still running after 1s - abandoning")
        } */
    }
}

// Shutdown gracefully shuts down the server
func (s *Server) Shutdown(timeout time.Duration) error {
	s.logger.Println("Shutting down server...")

	s.cancel()

	if err := s.listener.Close(); err != nil {
		s.logger.Printf("Error closing listener: %v", err)
	}

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		s.logger.Println("Server shutdown complete")
		return nil
	case <-time.After(timeout):
		s.logger.Printf("Shutdown timeout after %v, %d connections still active",
			timeout, atomic.LoadInt64(&s.activeConns))
		return errors.New("shutdown timeout")
	}
}