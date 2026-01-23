//go:build linux
// +build linux

package net

import (
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

var (
	ErrConnClosed = errors.New("connection closed")
	ErrTimeout    = errors.New("i/o timeout")
)

// Conn represents a network connection
type Conn interface {
	io.ReadWriteCloser

	// LocalAddr returns the local network address
	LocalAddr() string

	// RemoteAddr returns the remote network address
	RemoteAddr() string

	// SetDeadline sets read and write deadlines
	SetDeadline(t time.Time) error

	// SetReadDeadline sets the read deadline
	SetReadDeadline(t time.Time) error

	// SetWriteDeadline sets the write deadline
	SetWriteDeadline(t time.Time) error

	// CloseRead closes the read side of the connection
	CloseRead() error

	// CloseWrite closes the write side of the connection
	CloseWrite() error
}

type conn struct {
	fd         int
	remoteAddr string
	localAddr  string

	// State management
	closed    atomic.Bool
	mu        sync.Mutex
	closeChan chan struct{}
	closeOnce sync.Once

	// Deadlines
	readDeadline  atomic.Value // time.Time
	writeDeadline atomic.Value // time.Time

	// Callback for cleanup
	onClose func()
}

// Read reads data from the connection
func (c *conn) Read(b []byte) (int, error) {
	if c.closed.Load() {
		return 0, ErrConnClosed
	}

	// Check read deadline
	if deadline, ok := c.readDeadline.Load().(time.Time); ok && !deadline.IsZero() {
		if time.Now().After(deadline) {
			return 0, ErrTimeout
		}

		// Set socket read timeout
		timeout := time.Until(deadline)
		if timeout > 0 {
			tv := syscall.NsecToTimeval(timeout.Nanoseconds())
			if err := syscall.SetsockoptTimeval(c.fd, syscall.SOL_SOCKET, syscall.SO_RCVTIMEO, &tv); err != nil {
				return 0, fmt.Errorf("setsockopt SO_RCVTIMEO failed: %w", err)
			}
		}
	}

	n, err := syscall.Read(c.fd, b)
	if err != nil {
		if err == syscall.EAGAIN || err == syscall.EWOULDBLOCK {
			return 0, ErrTimeout
		}
		if err == syscall.ECONNRESET || err == syscall.EPIPE {
			c.Close()
			return 0, io.EOF
		}
		return n, fmt.Errorf("read failed: %w", err)
	}

	if n == 0 {
		// Connection closed by peer
		c.Close()
		return 0, io.EOF
	}

	return n, nil
}

// Write writes data to the connection
func (c *conn) Write(b []byte) (int, error) {
	if c.closed.Load() {
		return 0, ErrConnClosed
	}

	// Check write deadline
	if deadline, ok := c.writeDeadline.Load().(time.Time); ok && !deadline.IsZero() {
		if time.Now().After(deadline) {
			return 0, ErrTimeout
		}

		// Set socket write timeout
		timeout := time.Until(deadline)
		if timeout > 0 {
			tv := syscall.NsecToTimeval(timeout.Nanoseconds())
			if err := syscall.SetsockoptTimeval(c.fd, syscall.SOL_SOCKET, syscall.SO_SNDTIMEO, &tv); err != nil {
				return 0, fmt.Errorf("setsockopt SO_SNDTIMEO failed: %w", err)
			}
		}
	}

	totalWritten := 0
	for totalWritten < len(b) {
		n, err := syscall.Write(c.fd, b[totalWritten:])
		if err != nil {
			if err == syscall.EAGAIN || err == syscall.EWOULDBLOCK {
				return totalWritten, ErrTimeout
			}
			if err == syscall.ECONNRESET || err == syscall.EPIPE {
				c.Close()
				return totalWritten, io.ErrClosedPipe
			}
			return totalWritten, fmt.Errorf("write failed: %w", err)
		}
		totalWritten += n
	}

	return totalWritten, nil
}

// Close closes the connection
func (c *conn) Close() error {
	var err error
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		close(c.closeChan)
		err = syscall.Close(c.fd)

		// Call cleanup callback
		if c.onClose != nil {
			c.onClose()
		}
	})
	return err
}

// CloseRead shuts down the read side of the connection
func (c *conn) CloseRead() error {
	return syscall.Shutdown(c.fd, syscall.SHUT_RD)
}

// CloseWrite shuts down the write side of the connection
func (c *conn) CloseWrite() error {
	return syscall.Shutdown(c.fd, syscall.SHUT_WR)
}

// LocalAddr returns the local network address
func (c *conn) LocalAddr() string {
	return c.localAddr
}

// RemoteAddr returns the remote network address
func (c *conn) RemoteAddr() string {
	return c.remoteAddr
}

// SetDeadline sets both read and write deadlines
func (c *conn) SetDeadline(t time.Time) error {
	if err := c.SetReadDeadline(t); err != nil {
		return err
	}
	return c.SetWriteDeadline(t)
}

// SetReadDeadline sets the read deadline
func (c *conn) SetReadDeadline(t time.Time) error {
	c.readDeadline.Store(t)
	return nil
}

// SetWriteDeadline sets the write deadline
func (c *conn) SetWriteDeadline(t time.Time) error {
	c.writeDeadline.Store(t)
	return nil
}