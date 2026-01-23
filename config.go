//go:build linux
// +build linux

package net

import (
	"errors"
	"time"
)

// Config holds listener configuration
type Config struct {
	Network string // Only "tcp" supported for now
	Port    int    // Port to listen on

	// Socket options
	ReuseAddr bool // SO_REUSEADDR - allow binding to TIME_WAIT addresses
	ReusePort bool // SO_REUSEPORT - allow multiple processes on same port
	NoDelay   bool // TCP_NODELAY - disable Nagle's algorithm
	KeepAlive bool // SO_KEEPALIVE - enable TCP keepalive
	QuickAck  bool // TCP_QUICKACK - disable delayed ACKs

	// Advanced TCP options
	DeferAccept time.Duration // TCP_DEFER_ACCEPT - wait for data before accept
	FastOpen    bool          // TCP_FASTOPEN - enable TFO for lower latency

	// Buffer sizes (0 = use system defaults)
	SendBuffer int // SO_SNDBUF - send buffer size
	RecvBuffer int // SO_RCVBUF - receive buffer size

	// Connection limits
	Backlog  int // Listen backlog (SYN queue size)
	MaxConns int // Maximum concurrent connections (0 = unlimited)

	// Timeouts
	AcceptTimeout time.Duration // Timeout for accept operations

	// Observability
	Logger Logger // Optional structured logger
}

// DefaultConfig returns a production-ready default configuration
func DefaultConfig() *Config {
	return &Config{
		Network:       "tcp",
		Port:          8080,
		ReuseAddr:     true,
		ReusePort:     false,
		NoDelay:       true,
		KeepAlive:     true,
		QuickAck:      true,
		DeferAccept:   1 * time.Second,
		FastOpen:      true,
		SendBuffer:    0, // Use system default
		RecvBuffer:    0, // Use system default
		Backlog:       4096,
		MaxConns:      0, // Unlimited
		AcceptTimeout: 0, // No timeout
		Logger:        nil,
	}
}

// Validate checks if the configuration is valid
func (c *Config) Validate() error {
	if c.Network != "tcp" {
		return errors.New("only tcp network is supported")
	}

	if c.Port < 0 || c.Port > 65535 {
		return errors.New("port must be between 0 and 65535")
	}

	if c.Backlog < 0 {
		return errors.New("backlog must be non-negative")
	}

	if c.MaxConns < 0 {
		return errors.New("max_conns must be non-negative")
	}

	if c.SendBuffer < 0 {
		return errors.New("send_buffer must be non-negative")
	}

	if c.RecvBuffer < 0 {
		return errors.New("recv_buffer must be non-negative")
	}

	return nil
}

// WithPort sets the port
func (c *Config) WithPort(port int) *Config {
	c.Port = port
	return c
}

// WithReusePort enables SO_REUSEPORT
func (c *Config) WithReusePort(enable bool) *Config {
	c.ReusePort = enable
	return c
}

// WithMaxConns sets the maximum concurrent connections
func (c *Config) WithMaxConns(max int) *Config {
	c.MaxConns = max
	return c
}

// WithLogger sets the logger
func (c *Config) WithLogger(logger Logger) *Config {
	c.Logger = logger
	return c
}

// WithBacklog sets the listen backlog
func (c *Config) WithBacklog(backlog int) *Config {
	c.Backlog = backlog
	return c
}

// WithDeferAccept sets TCP_DEFER_ACCEPT timeout
func (c *Config) WithDeferAccept(duration time.Duration) *Config {
	c.DeferAccept = duration
	return c
}

// WithBufferSizes sets send and receive buffer sizes
func (c *Config) WithBufferSizes(send, recv int) *Config {
	c.SendBuffer = send
	c.RecvBuffer = recv
	return c
}