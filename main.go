// +build linux

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// TimeoutError implements net.Error for timeout detection
type TimeoutError struct{}

func (e *TimeoutError) Error() string   { return "i/o timeout" }
func (e *TimeoutError) Timeout() bool   { return true }
func (e *TimeoutError) Temporary() bool { return true }

// Listener defines the interface for accepting connections
type Listener interface {
	Accept() (Conn, error)
	Close() error
	Addr() string
}

// Conn defines the interface for reading and writing data
type Conn interface {
	Read(b []byte) (n int, err error)
	Write(b []byte) (n int, err error)
	Close() error
	RemoteAddr() string
	LocalAddr() string
	SetReadDeadline(t time.Time) error
	SetWriteDeadline(t time.Time) error
	SetDeadline(t time.Time) error
}

type conn struct {
	fd         int
	remoteAddr string
	localAddr  string
	mu         sync.Mutex
	closed     atomic.Bool
}

type listener struct {
	fd         int
	addr       string
	closed     atomic.Bool
	mu         sync.Mutex
}

// Config holds configuration for the listener
type Config struct {
	Network         string
	Port            int
	Backlog         int
	ReuseAddr       bool
	ReusePort       bool
	ReadTimeout     time.Duration
	WriteTimeout    time.Duration
	MaxConnections  int
}

// DefaultConfig returns a configuration with sensible defaults
func DefaultConfig() *Config {
	return &Config{
		Network:        "tcp",
		Backlog:        128,
		ReuseAddr:      true,
		ReusePort:      false,
		ReadTimeout:    30 * time.Second,
		WriteTimeout:   30 * time.Second,
		MaxConnections: 10000,
	}
}

// Listen creates a new listener with the given configuration
func Listen(cfg *Config) (Listener, error) {
	if cfg == nil {
		cfg = DefaultConfig()
	}

	if cfg.Network != "tcp" {
		return nil, errors.New("unsupported network")
	}

	if cfg.Port < 0 || cfg.Port > 65535 {
		return nil, errors.New("invalid port number")
	}

	// Create socket
	fd, err := syscall.Socket(syscall.AF_INET6, syscall.SOCK_STREAM|syscall.SOCK_NONBLOCK|syscall.SOCK_CLOEXEC, syscall.IPPROTO_TCP)
	if err != nil {
		return nil, fmt.Errorf("socket failed: %w", err)
	}

	cleanup := func() {
		syscall.Close(fd)
	}

	// Enable dual stack (IPv4 + IPv6)
	if err := syscall.SetsockoptInt(fd, syscall.IPPROTO_IPV6, syscall.IPV6_V6ONLY, 0); err != nil {
		cleanup()
		return nil, fmt.Errorf("setsockopt IPV6_V6ONLY failed: %w", err)
	}

	// SO_REUSEADDR: allow binding to address in TIME_WAIT
	if cfg.ReuseAddr {
		if err := syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1); err != nil {
			cleanup()
			return nil, fmt.Errorf("setsockopt SO_REUSEADDR failed: %w", err)
		}
	}

	// SO_REUSEPORT: allow multiple processes to bind to same port
	// Note: SO_REUSEPORT value is 15 on Linux
	if cfg.ReusePort {
		const SO_REUSEPORT = 15
		if err := syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, SO_REUSEPORT, 1); err != nil {
			cleanup()
			return nil, fmt.Errorf("setsockopt SO_REUSEPORT failed: %w", err)
		}
	}

	// Set TCP_NODELAY to disable Nagle's algorithm for lower latency
	if err := syscall.SetsockoptInt(fd, syscall.IPPROTO_TCP, syscall.TCP_NODELAY, 1); err != nil {
		cleanup()
		return nil, fmt.Errorf("setsockopt TCP_NODELAY failed: %w", err)
	}

	// Bind to all interfaces on specified port
	addr := &syscall.SockaddrInet6{
		Port: cfg.Port,
		Addr: [16]byte{},
	}

	if err := syscall.Bind(fd, addr); err != nil {
		cleanup()
		return nil, fmt.Errorf("bind failed: %w", err)
	}

	// Start listening with configured backlog
	backlog := cfg.Backlog
	if backlog <= 0 {
		backlog = 128
	}
	if err := syscall.Listen(fd, backlog); err != nil {
		cleanup()
		return nil, fmt.Errorf("listen failed: %w", err)
	}

	return &listener{
		fd:   fd,
		addr: fmt.Sprintf("[::]:%d", cfg.Port),
	}, nil
}

func (l *listener) Accept() (Conn, error) {
	l.mu.Lock()
	if l.closed.Load() {
		l.mu.Unlock()
		return nil, errors.New("listener closed")
	}
	l.mu.Unlock()

	// Accept with timeout/non-blocking behavior
	for {
		fd, sa, err := syscall.Accept(l.fd)
		if err != nil {
			if err == syscall.EAGAIN || err == syscall.EWOULDBLOCK {
				// Wait for socket to be readable
				time.Sleep(10 * time.Millisecond)
				continue
			}
			return nil, fmt.Errorf("accept failed: %w", err)
		}

		// Set socket to blocking mode for I/O operations
		if err := syscall.SetNonblock(fd, false); err != nil {
			syscall.Close(fd)
			return nil, fmt.Errorf("setnonblock failed: %w", err)
		}

		remoteAddr := formatSockaddr(sa)
		localAddr := l.addr

		return &conn{
			fd:         fd,
			remoteAddr: remoteAddr,
			localAddr:  localAddr,
		}, nil
	}
}

func (l *listener) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed.Load() {
		return errors.New("listener already closed")
	}

	l.closed.Store(true)
	return syscall.Close(l.fd)
}

func (l *listener) Addr() string {
	return l.addr
}

func (c *conn) Read(b []byte) (int, error) {
	if c.closed.Load() {
		return 0, io.ErrClosedPipe
	}

	n, err := syscall.Read(c.fd, b)
	if err != nil {
		if err == syscall.EAGAIN || err == syscall.EWOULDBLOCK {
			// With SO_RCVTIMEO set, EAGAIN/EWOULDBLOCK indicates timeout
			return 0, &TimeoutError{}
		}
		return 0, fmt.Errorf("read failed: %w", err)
	}

	if n == 0 {
		return 0, io.EOF
	}

	return n, nil
}
func (c *conn) Write(b []byte) (int, error) {
	if c.closed.Load() {
		return 0, io.ErrClosedPipe
	}

	totalWritten := 0
	for totalWritten < len(b) {
		n, err := syscall.Write(c.fd, b[totalWritten:])
		if err != nil {
			if err == syscall.EAGAIN || err == syscall.EWOULDBLOCK {
				time.Sleep(time.Millisecond)
				continue
			}
			return totalWritten, fmt.Errorf("write failed: %w", err)
		}
		totalWritten += n
	}

	return totalWritten, nil
}

func (c *conn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed.Load() {
		return nil
	}

	c.closed.Store(true)
	return syscall.Close(c.fd)
}

func (c *conn) RemoteAddr() string {
	return c.remoteAddr
}

func (c *conn) LocalAddr() string {
	return c.localAddr
}

func (c *conn) SetReadDeadline(t time.Time) error {
	if t.IsZero() {
		// Clear timeout
		tv := syscall.Timeval{Sec: 0, Usec: 0}
		return syscall.SetsockoptTimeval(c.fd, syscall.SOL_SOCKET, syscall.SO_RCVTIMEO, &tv)
	}
	
	d := time.Until(t)
	if d <= 0 {
		// Deadline already passed, set minimal timeout
		d = 1 * time.Microsecond
	}
	
	tv := syscall.NsecToTimeval(d.Nanoseconds())
	return syscall.SetsockoptTimeval(c.fd, syscall.SOL_SOCKET, syscall.SO_RCVTIMEO, &tv)
}

func (c *conn) SetWriteDeadline(t time.Time) error {
	if t.IsZero() {
		tv := syscall.Timeval{Sec: 0, Usec: 0}
		return syscall.SetsockoptTimeval(c.fd, syscall.SOL_SOCKET, syscall.SO_SNDTIMEO, &tv)
	}
	
	d := time.Until(t)
	if d <= 0 {
		d = 1 * time.Microsecond
	}
	
	tv := syscall.NsecToTimeval(d.Nanoseconds())
	return syscall.SetsockoptTimeval(c.fd, syscall.SOL_SOCKET, syscall.SO_SNDTIMEO, &tv)
}

func (c *conn) SetDeadline(t time.Time) error {
	if err := c.SetReadDeadline(t); err != nil {
		return err
	}
	return c.SetWriteDeadline(t)
}

func formatSockaddr(sa syscall.Sockaddr) string {
	switch addr := sa.(type) {
	case *syscall.SockaddrInet4:
		return fmt.Sprintf("%d.%d.%d.%d:%d",
			addr.Addr[0], addr.Addr[1], addr.Addr[2], addr.Addr[3], addr.Port)
	case *syscall.SockaddrInet6:
		return fmt.Sprintf("[%x:%x:%x:%x:%x:%x:%x:%x]:%d",
			uint16(addr.Addr[0])<<8|uint16(addr.Addr[1]),
			uint16(addr.Addr[2])<<8|uint16(addr.Addr[3]),
			uint16(addr.Addr[4])<<8|uint16(addr.Addr[5]),
			uint16(addr.Addr[6])<<8|uint16(addr.Addr[7]),
			uint16(addr.Addr[8])<<8|uint16(addr.Addr[9]),
			uint16(addr.Addr[10])<<8|uint16(addr.Addr[11]),
			uint16(addr.Addr[12])<<8|uint16(addr.Addr[13]),
			uint16(addr.Addr[14])<<8|uint16(addr.Addr[15]),
			addr.Port)
	default:
		return "unknown"
	}
}

// Dial connects to a TCP address
func Dial(network, address string, port int) (Conn, error) {
	if network != "tcp" {
		return nil, errors.New("unsupported network")
	}

	// Create socket
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, syscall.IPPROTO_TCP)
	if err != nil {
		return nil, fmt.Errorf("socket failed: %w", err)
	}

	cleanup := func() {
		syscall.Close(fd)
	}

	// Set TCP_NODELAY
	if err := syscall.SetsockoptInt(fd, syscall.IPPROTO_TCP, syscall.TCP_NODELAY, 1); err != nil {
		cleanup()
		return nil, fmt.Errorf("setsockopt TCP_NODELAY failed: %w", err)
	}

	// Parse address (simple IPv4 for localhost)
	var addr syscall.SockaddrInet4
	addr.Port = port
	
	if address == "localhost" || address == "127.0.0.1" {
		addr.Addr = [4]byte{127, 0, 0, 1}
	} else {
		cleanup()
		return nil, fmt.Errorf("only localhost supported in Dial")
	}

	// Connect
	if err := syscall.Connect(fd, &addr); err != nil {
		cleanup()
		return nil, fmt.Errorf("connect failed: %w", err)
	}

	remoteAddr := fmt.Sprintf("%d.%d.%d.%d:%d",
		addr.Addr[0], addr.Addr[1], addr.Addr[2], addr.Addr[3], addr.Port)

	return &conn{
		fd:         fd,
		remoteAddr: remoteAddr,
		localAddr:  "client",
	}, nil
}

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
	}
}

// Serve starts accepting connections
func (s *Server) Serve() error {
	s.logger.Printf("Server listening on %s", s.listener.Addr())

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

func (s *Server) handleConnection(conn Conn) {
	defer func() {
		conn.Close()
		atomic.AddInt64(&s.activeConns, -1)
		s.wg.Done()
	}()

	s.handler(conn)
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

func main() {
	cfg := DefaultConfig()
	cfg.Port = 8080

	listener, err := Listen(cfg)
	if err != nil {
		log.Fatalf("Failed to create listener: %v", err)
	}

	handler := func(conn Conn) {
		defer func() {
			if r := recover(); r != nil {
				log.Printf("Recovered from panic in handler: %v", r)
			}
		}()

		// Set read timeout
		conn.SetReadDeadline(time.Now().Add(30 * time.Second))

		buffer := make([]byte, 4096)
		n, err := conn.Read(buffer)
		if err != nil {
			if err != io.EOF {
				log.Printf("Read error from %s: %v", conn.RemoteAddr(), err)
			}
			return
		}

		request := string(buffer[:n])
		log.Printf("Received %d bytes from %s", n, conn.RemoteAddr())

		var method, path string
		fmt.Sscanf(request, "%s %s", &method, &path)

		var body string
		statusCode := "200 OK"
		
		switch path {
		case "/":
			body = "Hello from production-ready net package!"
		case "/about":
			body = "Built with raw syscalls - production ready!"
		case "/health":
			body = "OK"
		default:
			body = "404 Not Found"
			statusCode = "404 Not Found"
		}

		response := fmt.Sprintf(
			"HTTP/1.1 %s\r\n"+
				"Content-Type: text/plain\r\n"+
				"Content-Length: %d\r\n"+
				"Connection: close\r\n"+
				"Server: custom-net/1.0\r\n"+
				"\r\n"+
				"%s",
			statusCode, len(body), body,
		)

		// Set write timeout
		conn.SetWriteDeadline(time.Now().Add(30 * time.Second))

		if _, err := conn.Write([]byte(response)); err != nil {
			log.Printf("Write error to %s: %v", conn.RemoteAddr(), err)
		}
	}

	server := NewServer(listener, handler, cfg.MaxConnections)

	// Handle graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	go func() {
		<-sigChan
		log.Println("Received shutdown signal")
		if err := server.Shutdown(30 * time.Second); err != nil {
			log.Printf("Shutdown error: %v", err)
		}
	}()

	fmt.Println("Server listening on :8080")
	fmt.Println("Test with: curl http://localhost:8080")
	fmt.Println("Press Ctrl+C to shutdown gracefully")

	if err := server.Serve(); err != nil {
		log.Fatalf("Server error: %v", err)
	}
}