//go:build linux
// +build linux

package net

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

var (
	ErrListenerClosed   = errors.New("listener closed")
	ErrMaxConnsReached  = errors.New("max connections reached")
	ErrInvalidConfig    = errors.New("invalid configuration")
	ErrAcceptTimeout    = errors.New("accept timeout")
)

// Listener defines the interface for accepting connections
type Listener interface {
	Accept() (Conn, error)
	AcceptContext(ctx context.Context) (Conn, error)
	Close() error
	GracefulShutdown(timeout time.Duration) error
	Addr() string
	Stats() ListenerStats
}

// ListenerStats provides runtime statistics
type ListenerStats struct {
	ActiveConns   int64
	TotalAccepted int64
	TotalRejected int64
	TotalErrors   int64
}

type listener struct {
	// Core socket
	fd   int
	epfd int // epoll file descriptor
	addr string

	// State management
	closed     atomic.Bool
	mu         sync.RWMutex
	closeChan  chan struct{}
	shutdownWg sync.WaitGroup

	// Connection tracking
	activeConns   atomic.Int64
	totalAccepted atomic.Int64
	totalRejected atomic.Int64
	totalErrors   atomic.Int64

	// Configuration
	maxConns      int
	acceptTimeout time.Duration

	// Logging/Metrics hooks
	logger Logger
}

// Logger interface for structured logging
type Logger interface {
	Debug(msg string, fields ...any)
	Info(msg string, fields ...any)
	Error(msg string, fields ...any)
}

// Listen creates a new production-grade listener
func Listen(cfg *Config) (Listener, error) {
	if cfg == nil {
		cfg = DefaultConfig()
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid config: %w", err)
	}

	if cfg.Network != "tcp" {
		return nil, errors.New("unsupported network")
	}

	// Create socket with non-blocking, close-on-exec flags
	fd, err := syscall.Socket(
		syscall.AF_INET6,
		syscall.SOCK_STREAM|syscall.SOCK_NONBLOCK|syscall.SOCK_CLOEXEC,
		syscall.IPPROTO_TCP,
	)
	if err != nil {
		return nil, fmt.Errorf("socket creation failed: %w", err)
	}

	cleanup := func() {
		syscall.Close(fd)
	}

	// Configure socket options
	if err := configureTCPSocket(fd, cfg); err != nil {
		cleanup()
		return nil, err
	}

	// Bind to address
	addr := &syscall.SockaddrInet6{
		Port: cfg.Port,
		Addr: [16]byte{}, // [::] - all interfaces
	}

	if err := syscall.Bind(fd, addr); err != nil {
		cleanup()
		return nil, fmt.Errorf("bind failed: %w", err)
	}

	// Start listening
	backlog := cfg.Backlog
	if backlog <= 0 {
		backlog = 4096 // Production default
	}
	if err := syscall.Listen(fd, backlog); err != nil {
		cleanup()
		return nil, fmt.Errorf("listen failed: %w", err)
	}

	// Create epoll instance
	epfd, err := syscall.EpollCreate1(syscall.EPOLL_CLOEXEC)
	if err != nil {
		cleanup()
		return nil, fmt.Errorf("epoll_create1 failed: %w", err)
	}

	// Register listener socket with epoll
	event := syscall.EpollEvent{
		Events: syscall.EPOLLIN, // Wait for incoming connections
		Fd:     int32(fd),
	}
	if err := syscall.EpollCtl(epfd, syscall.EPOLL_CTL_ADD, fd, &event); err != nil {
		syscall.Close(epfd)
		cleanup()
		return nil, fmt.Errorf("epoll_ctl failed: %w", err)
	}

	l := &listener{
		fd:            fd,
		epfd:          epfd,
		addr:          fmt.Sprintf("[::]:%d", cfg.Port),
		closeChan:     make(chan struct{}),
		maxConns:      cfg.MaxConns,
		acceptTimeout: cfg.AcceptTimeout,
		logger:        cfg.Logger,
	}

	if l.logger != nil {
		l.logger.Info("listener started",
			"addr", l.addr,
			"backlog", backlog,
			"max_conns", l.maxConns,
		)
	}

	return l, nil
}

// configureTCPSocket sets production-grade socket options
func configureTCPSocket(fd int, cfg *Config) error {
	// Enable dual stack (IPv4 + IPv6)
	if err := syscall.SetsockoptInt(fd, syscall.IPPROTO_IPV6, syscall.IPV6_V6ONLY, 0); err != nil {
		return fmt.Errorf("setsockopt IPV6_V6ONLY failed: %w", err)
	}

	// SO_REUSEADDR: allow binding to address in TIME_WAIT
	if cfg.ReuseAddr {
		if err := syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1); err != nil {
			return fmt.Errorf("setsockopt SO_REUSEADDR failed: %w", err)
		}
	}

	// SO_REUSEPORT: allow multiple processes to bind to same port
	if cfg.ReusePort {
		const SO_REUSEPORT = 15
		if err := syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, SO_REUSEPORT, 1); err != nil {
			return fmt.Errorf("setsockopt SO_REUSEPORT failed: %w", err)
		}
	}

	// TCP_NODELAY: disable Nagle's algorithm for lower latency
	if cfg.NoDelay {
		if err := syscall.SetsockoptInt(fd, syscall.IPPROTO_TCP, syscall.TCP_NODELAY, 1); err != nil {
			return fmt.Errorf("setsockopt TCP_NODELAY failed: %w", err)
		}
	}

	// TCP_DEFER_ACCEPT: don't wake up listener until data arrives
	// Reduces CPU usage for connections that send data immediately (HTTP, etc.)
	if cfg.DeferAccept > 0 {
		const TCP_DEFER_ACCEPT = 9
		seconds := int(cfg.DeferAccept.Seconds())
		if seconds > 0 {
			if err := syscall.SetsockoptInt(fd, syscall.IPPROTO_TCP, TCP_DEFER_ACCEPT, seconds); err != nil {
				return fmt.Errorf("setsockopt TCP_DEFER_ACCEPT failed: %w", err)
			}
		}
	}

	// TCP_FASTOPEN: enable TCP Fast Open for lower latency
	if cfg.FastOpen {
		const TCP_FASTOPEN = 23
		queueLen := 256 // Queue length for pending TFO connections
		if err := syscall.SetsockoptInt(fd, syscall.IPPROTO_TCP, TCP_FASTOPEN, queueLen); err != nil {
			// Non-fatal: TFO might not be supported
			if cfg.Logger != nil {
				cfg.Logger.Debug("TCP_FASTOPEN not supported", "error", err)
			}
		}
	}

	// SO_KEEPALIVE: detect dead connections
	if cfg.KeepAlive {
		if err := syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_KEEPALIVE, 1); err != nil {
			return fmt.Errorf("setsockopt SO_KEEPALIVE failed: %w", err)
		}

		// TCP_KEEPIDLE: time before first keepalive probe
		const TCP_KEEPIDLE = 4
		if err := syscall.SetsockoptInt(fd, syscall.IPPROTO_TCP, TCP_KEEPIDLE, 60); err != nil {
			return fmt.Errorf("setsockopt TCP_KEEPIDLE failed: %w", err)
		}

		// TCP_KEEPINTVL: interval between keepalive probes
		const TCP_KEEPINTVL = 5
		if err := syscall.SetsockoptInt(fd, syscall.IPPROTO_TCP, TCP_KEEPINTVL, 10); err != nil {
			return fmt.Errorf("setsockopt TCP_KEEPINTVL failed: %w", err)
		}

		// TCP_KEEPCNT: number of keepalive probes
		const TCP_KEEPCNT = 6
		if err := syscall.SetsockoptInt(fd, syscall.IPPROTO_TCP, TCP_KEEPCNT, 6); err != nil {
			return fmt.Errorf("setsockopt TCP_KEEPCNT failed: %w", err)
		}
	}

	// TCP_QUICKACK: disable delayed ACKs for lower latency
	if cfg.QuickAck {
		const TCP_QUICKACK = 12
		if err := syscall.SetsockoptInt(fd, syscall.IPPROTO_TCP, TCP_QUICKACK, 1); err != nil {
			// Non-fatal
			if cfg.Logger != nil {
				cfg.Logger.Debug("TCP_QUICKACK failed", "error", err)
			}
		}
	}

	// Set send/receive buffer sizes
	if cfg.SendBuffer > 0 {
		if err := syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_SNDBUF, cfg.SendBuffer); err != nil {
			return fmt.Errorf("setsockopt SO_SNDBUF failed: %w", err)
		}
	}

	if cfg.RecvBuffer > 0 {
		if err := syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_RCVBUF, cfg.RecvBuffer); err != nil {
			return fmt.Errorf("setsockopt SO_RCVBUF failed: %w", err)
		}
	}

	return nil
}

// Accept accepts a new connection (blocking)
func (l *listener) Accept() (Conn, error) {
	return l.AcceptContext(context.Background())
}

// AcceptContext accepts a new connection with context support
func (l *listener) AcceptContext(ctx context.Context) (Conn, error) {
	// Check if listener is closed
	if l.closed.Load() {
		return nil, ErrListenerClosed
	}

	// Check connection limit
	if l.maxConns > 0 {
		if l.activeConns.Load() >= int64(l.maxConns) {
			l.totalRejected.Add(1)
			return nil, ErrMaxConnsReached
		}
	}

	events := make([]syscall.EpollEvent, 1)

	for {
		// Check context cancellation
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-l.closeChan:
			return nil, ErrListenerClosed
		default:
		}

		// Check if listener was closed
		if l.closed.Load() {
			return nil, ErrListenerClosed
		}

		// Wait for events with timeout
		timeout := 100 // 100ms
		n, err := syscall.EpollWait(l.epfd, events, timeout)

		if err != nil {
			if err == syscall.EINTR {
				// Interrupted system call, retry
				continue
			}
			l.totalErrors.Add(1)
			return nil, fmt.Errorf("epoll_wait failed: %w", err)
		}

		if n == 0 {
			// Timeout, check context and retry
			continue
		}

		// Accept connection
		connFd, sa, err := syscall.Accept(l.fd)
		if err != nil {
			if err == syscall.EAGAIN || err == syscall.EWOULDBLOCK {
				// Spurious wakeup, retry
				continue
			}
			if err == syscall.EINTR {
				// Interrupted, retry
				continue
			}
			if err == syscall.EMFILE || err == syscall.ENFILE {
				// Too many open files
				l.totalRejected.Add(1)
				if l.logger != nil {
					l.logger.Error("accept failed: too many open files", "error", err)
				}
				// Wait a bit before retrying
				time.Sleep(100 * time.Millisecond)
				continue
			}

			l.totalErrors.Add(1)
			return nil, fmt.Errorf("accept failed: %w", err)
		}

		// Set accepted socket to blocking mode for I/O operations
		if err := syscall.SetNonblock(connFd, false); err != nil {
			syscall.Close(connFd)
			l.totalErrors.Add(1)
			return nil, fmt.Errorf("setnonblock failed: %w", err)
		}

		// Increment counters
		l.activeConns.Add(1)
		l.totalAccepted.Add(1)

		remoteAddr := formatSockaddr(sa)
		localAddr := l.addr

		conn := &conn{
			fd:         connFd,
			remoteAddr: remoteAddr,
			localAddr:  localAddr,
			closeChan:  make(chan struct{}),
			onClose: func() {
				l.activeConns.Add(-1)
				l.shutdownWg.Done()
			},
		}

		l.shutdownWg.Add(1)

		if l.logger != nil {
			l.logger.Debug("accepted connection",
				"remote", remoteAddr,
				"active_conns", l.activeConns.Load(),
			)
		}

		return conn, nil
	}
}

// Close immediately closes the listener
func (l *listener) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed.Load() {
		return nil
	}

	l.closed.Store(true)
	close(l.closeChan)

	if l.logger != nil {
		l.logger.Info("listener closing", "addr", l.addr)
	}

	// Close epoll
	if err := syscall.Close(l.epfd); err != nil {
		if l.logger != nil {
			l.logger.Error("failed to close epoll", "error", err)
		}
	}

	// Close listener socket
	return syscall.Close(l.fd)
}

// GracefulShutdown gracefully shuts down the listener
// It stops accepting new connections and waits for existing connections to close
func (l *listener) GracefulShutdown(timeout time.Duration) error {
	l.mu.Lock()
	if l.closed.Load() {
		l.mu.Unlock()
		return nil
	}

	l.closed.Store(true)
	close(l.closeChan)
	l.mu.Unlock()

	if l.logger != nil {
		l.logger.Info("graceful shutdown initiated",
			"addr", l.addr,
			"timeout", timeout,
			"active_conns", l.activeConns.Load(),
		)
	}

	// Close listener socket (stop accepting new connections)
	if err := syscall.Close(l.fd); err != nil {
		if l.logger != nil {
			l.logger.Error("failed to close listener socket", "error", err)
		}
	}

	// Wait for existing connections to close
	done := make(chan struct{})
	go func() {
		l.shutdownWg.Wait()
		close(done)
	}()

	select {
	case <-done:
		if l.logger != nil {
			l.logger.Info("graceful shutdown completed", "addr", l.addr)
		}
	case <-time.After(timeout):
		if l.logger != nil {
			l.logger.Error("graceful shutdown timeout",
				"addr", l.addr,
				"remaining_conns", l.activeConns.Load(),
			)
		}
		return fmt.Errorf("shutdown timeout: %d connections still active", l.activeConns.Load())
	}

	// Close epoll
	return syscall.Close(l.epfd)
}

// Addr returns the listener's network address
func (l *listener) Addr() string {
	return l.addr
}

// Stats returns current listener statistics
func (l *listener) Stats() ListenerStats {
	return ListenerStats{
		ActiveConns:   l.activeConns.Load(),
		TotalAccepted: l.totalAccepted.Load(),
		TotalRejected: l.totalRejected.Load(),
		TotalErrors:   l.totalErrors.Load(),
	}
}

// formatSockaddr formats a sockaddr into a string address
func formatSockaddr(sa syscall.Sockaddr) string {
	switch addr := sa.(type) {
	case *syscall.SockaddrInet4:
		return fmt.Sprintf("%d.%d.%d.%d:%d",
			addr.Addr[0], addr.Addr[1], addr.Addr[2], addr.Addr[3], addr.Port)
	case *syscall.SockaddrInet6:
		// Compress zeros per RFC 5952
		return fmt.Sprintf("[%s]:%d", formatIPv6(addr.Addr), addr.Port)
	default:
		return "unknown"
	}
}

// formatIPv6 formats an IPv6 address with zero compression
func formatIPv6(addr [16]byte) string {
	// Convert to 16-bit groups
	groups := make([]uint16, 8)
	for i := 0; i < 8; i++ {
		groups[i] = uint16(addr[i*2])<<8 | uint16(addr[i*2+1])
	}

	// Find longest run of zeros for compression
	maxStart, maxLen := -1, 0
	start, length := -1, 0

	for i := 0; i < 8; i++ {
		if groups[i] == 0 {
			if start == -1 {
				start = i
			}
			length++
		} else {
			if length > maxLen {
				maxStart, maxLen = start, length
			}
			start, length = -1, 0
		}
	}
	if length > maxLen {
		maxStart, maxLen = start, length
	}

	// Build string
	result := ""
	for i := 0; i < 8; i++ {
		if maxLen > 1 && i == maxStart {
			result += ":"
			if i == 0 {
				result += ":"
			}
			i += maxLen - 1
		} else {
			if i > 0 && !(maxLen > 1 && i == maxStart+maxLen) {
				result += ":"
			}
			result += fmt.Sprintf("%x", groups[i])
		}
	}

	return result
}