//go:build linux
// +build linux
//listener.go

package net

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// Listener defines the interface for accepting connections
type Listener interface {
	Accept() (Conn, error)
	Close() error
	Addr() string
}

type listener struct {
	fd     int
	addr   string
	closed atomic.Bool
	mu     sync.Mutex
}

// Config holds configuration for the listener
type Config struct {
	Network        string
	Port           int
	Backlog        int
	ReuseAddr      bool
	ReusePort      bool
	ReadTimeout    time.Duration
	WriteTimeout   time.Duration
	MaxConnections int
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
		return &conn{
			fd:         fd,
			remoteAddr: remoteAddr,
			localAddr:  l.addr,
			closeChan:  make(chan struct{}),
		}, nil
	}
}

func (l *listener) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed.Load() {
		return nil
	}
	l.closed.Store(true)
	return syscall.Close(l.fd)
}

func (l *listener) Addr() string {
	return l.addr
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