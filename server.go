//go:build linux
// +build linux

package net

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrServerClosed = errors.New("server closed")
)

// Server wraps a listener and handles connections with a handler function
type Server struct {
	listener       Listener
	handler        func(Conn)
	maxConnections int
	
	// State
	mu          sync.Mutex
	closed      atomic.Bool
	shutdownCtx context.Context
	shutdown    context.CancelFunc
	wg          sync.WaitGroup
	readyChan   chan struct{}
	readyOnce   sync.Once
	
	// Connection tracking
	activeConns atomic.Int64
	semaphore   chan struct{} // For limiting connections
}

// NewServer creates a new server with the given listener and handler
func NewServer(listener Listener, handler func(Conn), maxConnections int) *Server {
	ctx, cancel := context.WithCancel(context.Background())
	
	var sem chan struct{}
	if maxConnections > 0 {
		sem = make(chan struct{}, maxConnections)
	}
	
	return &Server{
		listener:       listener,
		handler:        handler,
		maxConnections: maxConnections,
		shutdownCtx:    ctx,
		shutdown:       cancel,
		readyChan:      make(chan struct{}),
		semaphore:      sem,
	}
}

// Serve starts accepting connections and handling them
func (s *Server) Serve() error {
	// Signal that server is ready
	s.readyOnce.Do(func() {
		close(s.readyChan)
	})
	
	for {
		// Check if server is closed
		select {
		case <-s.shutdownCtx.Done():
			return ErrServerClosed
		default:
		}
		
		// Accept connection with context
		conn, err := s.listener.AcceptContext(s.shutdownCtx)
		if err != nil {
			if err == ErrListenerClosed || err == context.Canceled {
				return ErrServerClosed
			}
			// Log error but continue accepting
			if cfg := s.getConfig(); cfg != nil && cfg.Logger != nil {
				cfg.Logger.Error("accept error", "error", err)
			}
			continue
		}
		
		// Apply connection limit
		if s.maxConnections > 0 {
			select {
			case s.semaphore <- struct{}{}:
				// Got slot, proceed
			case <-s.shutdownCtx.Done():
				conn.Close()
				return ErrServerClosed
			}
		}
		
		// Handle connection in goroutine
		s.wg.Add(1)
		s.activeConns.Add(1)
		go func(c Conn) {
			defer func() {
				c.Close()
				s.activeConns.Add(-1)
				s.wg.Done()
				if s.semaphore != nil {
					<-s.semaphore // Release slot
				}
			}()
			
			s.handler(c)
		}(conn)
	}
}

// Ready returns a channel that is closed when the server is ready to accept connections
func (s *Server) Ready() <-chan struct{} {
	return s.readyChan
}

// Shutdown gracefully shuts down the server
func (s *Server) Shutdown(timeout time.Duration) error {
	s.mu.Lock()
	if s.closed.Load() {
		s.mu.Unlock()
		return nil
	}
	s.closed.Store(true)
	s.shutdown() // Cancel context to stop accepting
	s.mu.Unlock()
	
	// Wait for all handlers to finish or timeout
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	
	select {
	case <-done:
		// All handlers finished
		return s.listener.Close()
	case <-time.After(timeout):
		// Timeout - force close listener
		s.listener.Close()
		return errors.New("shutdown timeout")
	}
}

// Close immediately closes the server
func (s *Server) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	
	if s.closed.Load() {
		return nil
	}
	s.closed.Store(true)
	s.shutdown()
	
	return s.listener.Close()
}

// Stats returns server statistics
func (s *Server) Stats() struct {
	ActiveConnections int64
	ListenerStats     ListenerStats
} {
	return struct {
		ActiveConnections int64
		ListenerStats     ListenerStats
	}{
		ActiveConnections: s.activeConns.Load(),
		ListenerStats:     s.listener.Stats(),
	}
}

// Helper to get config from listener (type assertion)
func (s *Server) getConfig() *Config {
	// This is a helper - in real code you might store config in Server
	return nil
}