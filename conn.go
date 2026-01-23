//go:build linux
// +build linux

package net

import (
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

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
	fd            int
	remoteAddr    string
	localAddr     string
	mu            sync.Mutex
	readDeadline  time.Time
	writeDeadline time.Time
	closed        atomic.Bool
	closeChan     chan struct{}
	once          sync.Once
}

func (c *conn) Read(b []byte) (int, error) {
    if c.closed.Load() {
        return 0, io.ErrClosedPipe
    }

    c.mu.Lock()
    deadline := c.readDeadline
    c.mu.Unlock()

    // Set timeout once
    if !deadline.IsZero() {
        tv := syscall.NsecToTimeval(time.Until(deadline).Nanoseconds())
        _ = syscall.SetsockoptTimeval(c.fd, syscall.SOL_SOCKET, syscall.SO_RCVTIMEO, &tv)
    } else {
        // Clear timeout
        _ = syscall.SetsockoptTimeval(c.fd, syscall.SOL_SOCKET, syscall.SO_RCVTIMEO, &syscall.Timeval{})
    }

    n, err := syscall.Read(c.fd, b)

	if err == syscall.EINTR {
		// retry unless deadline expired or closed
		if c.closed.Load() {
			return 0, io.ErrClosedPipe
		}
		if !deadline.IsZero() && time.Now().After(deadline) {
			return 0, &TimeoutError{}
		}
		return c.Read(b) // retry
	}

	// Check again if closed during read
	if c.closed.Load() {
		return 0, io.ErrClosedPipe
	}

	if err == nil {
		if n == 0 {
			return 0, io.EOF
		}
		return n, nil
	}

	// Handle timeout errors
	if !deadline.IsZero() && time.Now().After(deadline) {
		return 0, &TimeoutError{}
	}

	if errors.Is(err, syscall.EBADF) {
		return 0, io.ErrClosedPipe
	}

	return 0, err
}

func (c *conn) Write(b []byte) (int, error) {
    written := 0
    for written < len(b) {
        if c.closed.Load() {
            return written, io.ErrClosedPipe
        }

        c.mu.Lock()
        deadline := c.writeDeadline
        c.mu.Unlock()

        // Set write timeout
        if !deadline.IsZero() {
            tv := syscall.NsecToTimeval(time.Until(deadline).Nanoseconds())
            _ = syscall.SetsockoptTimeval(c.fd, syscall.SOL_SOCKET, syscall.SO_SNDTIMEO, &tv)
        } else {
            _ = syscall.SetsockoptTimeval(c.fd, syscall.SOL_SOCKET, syscall.SO_SNDTIMEO, &syscall.Timeval{})
        }

        n, err := syscall.Write(c.fd, b[written:])

		if err == syscall.EINTR {
			if c.closed.Load() {
				return written, io.ErrClosedPipe
			}
			if !deadline.IsZero() && time.Now().After(deadline) {
				return written, &TimeoutError{}
			}
			continue // retry write
		}

		if err == nil {
			written += n
			continue
		}

		if err == syscall.EAGAIN || err == syscall.EWOULDBLOCK {
			if !deadline.IsZero() && time.Now().After(deadline) {
				return written, &TimeoutError{}
			}
			continue
		}

		if c.closed.Load() {
			return written, io.ErrClosedPipe
		}

		return written, err
	}

	return written, nil
}

func (c *conn) Close() error {
	var err error
	c.once.Do(func() {
		c.closed.Store(true)

		_ = syscall.Shutdown(c.fd, syscall.SHUT_RDWR)
	})

	return err
}

func (c *conn) RemoteAddr() string {
	return c.remoteAddr
}

func (c *conn) LocalAddr() string {
	return c.localAddr
}

func (c *conn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	c.readDeadline = t
	c.mu.Unlock()
	return nil
}

func (c *conn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	c.writeDeadline = t
	c.mu.Unlock()
	return nil
}

func (c *conn) SetDeadline(t time.Time) error {
	if err := c.SetReadDeadline(t); err != nil {
		return err
	}
	return c.SetWriteDeadline(t)
}
