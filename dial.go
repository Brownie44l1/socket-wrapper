//go:build linux
// +build linux

package net

import (
	"errors"
	"fmt"
	"syscall"
	"time"
)

// TimeoutError represents a timeout error
type TimeoutError struct {
	err string
}

func (e *TimeoutError) Error() string {
	return e.err
}

func (e *TimeoutError) Timeout() bool {
	return true
}

func (e *TimeoutError) Temporary() bool {
	return true
}

// Dial connects to the address on the named network
func Dial(network, host string, port int) (Conn, error) {
	if network != "tcp" {
		return nil, errors.New("unsupported network")
	}
	
	// Create socket
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	if err != nil {
		return nil, fmt.Errorf("socket creation failed: %w", err)
	}
	
	cleanup := func() {
		syscall.Close(fd)
	}
	
	// Parse address
	ip, err := parseHost(host)
	if err != nil {
		cleanup()
		return nil, err
	}
	
	// Connect
	addr := &syscall.SockaddrInet4{
		Port: port,
		Addr: ip,
	}
	
	if err := syscall.Connect(fd, addr); err != nil {
		cleanup()
		return nil, fmt.Errorf("connect failed: %w", err)
	}
	
	// Set TCP_NODELAY for low latency
	if err := syscall.SetsockoptInt(fd, syscall.IPPROTO_TCP, syscall.TCP_NODELAY, 1); err != nil {
		cleanup()
		return nil, fmt.Errorf("setsockopt TCP_NODELAY failed: %w", err)
	}
	
	localAddr, err := getLocalAddr(fd)
	if err != nil {
		cleanup()
		return nil, err
	}
	
	remoteAddr := fmt.Sprintf("%s:%d", host, port)
	
	return &conn{
		fd:         fd,
		remoteAddr: remoteAddr,
		localAddr:  localAddr,
		closeChan:  make(chan struct{}),
	}, nil
}

// DialTimeout connects with a timeout
func DialTimeout(network, host string, port int, timeout time.Duration) (Conn, error) {
	if network != "tcp" {
		return nil, errors.New("unsupported network")
	}
	
	// Create non-blocking socket
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM|syscall.SOCK_NONBLOCK, 0)
	if err != nil {
		return nil, fmt.Errorf("socket creation failed: %w", err)
	}
	
	cleanup := func() {
		syscall.Close(fd)
	}
	
	// Parse address
	ip, err := parseHost(host)
	if err != nil {
		cleanup()
		return nil, err
	}
	
	// Connect (non-blocking)
	addr := &syscall.SockaddrInet4{
		Port: port,
		Addr: ip,
	}
	
	err = syscall.Connect(fd, addr)
	if err != nil && err != syscall.EINPROGRESS {
		cleanup()
		return nil, fmt.Errorf("connect failed: %w", err)
	}
	
	// Wait for connection to complete
	if err == syscall.EINPROGRESS {
		// Use select to wait with timeout
		fds := &syscall.FdSet{}
		FD_SET(fd, fds)
		
		tv := syscall.NsecToTimeval(timeout.Nanoseconds())
		n, err := syscall.Select(fd+1, nil, fds, nil, &tv)
		if err != nil {
			cleanup()
			return nil, fmt.Errorf("select failed: %w", err)
		}
		
		if n == 0 {
			cleanup()
			return nil, &TimeoutError{err: "connection timeout"}
		}
		
		// Check if connection succeeded
		var soErr int
		soErr, err = syscall.GetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_ERROR)
		if err != nil {
			cleanup()
			return nil, fmt.Errorf("getsockopt failed: %w", err)
		}
		
		if soErr != 0 {
			cleanup()
			return nil, fmt.Errorf("connection failed: %v", syscall.Errno(soErr))
		}
	}
	
	// Set socket to blocking mode
	if err := syscall.SetNonblock(fd, false); err != nil {
		cleanup()
		return nil, fmt.Errorf("setnonblock failed: %w", err)
	}
	
	// Set TCP_NODELAY
	if err := syscall.SetsockoptInt(fd, syscall.IPPROTO_TCP, syscall.TCP_NODELAY, 1); err != nil {
		cleanup()
		return nil, fmt.Errorf("setsockopt TCP_NODELAY failed: %w", err)
	}
	
	localAddr, err := getLocalAddr(fd)
	if err != nil {
		cleanup()
		return nil, err
	}
	
	remoteAddr := fmt.Sprintf("%s:%d", host, port)
	
	return &conn{
		fd:         fd,
		remoteAddr: remoteAddr,
		localAddr:  localAddr,
		closeChan:  make(chan struct{}),
	}, nil
}

// parseHost converts a hostname to IPv4 address
func parseHost(host string) ([4]byte, error) {
	// Simple IPv4 parsing
	var ip [4]byte
	
	// Handle localhost
	if host == "localhost" {
		return [4]byte{127, 0, 0, 1}, nil
	}
	
	// Parse IP address
	n, err := fmt.Sscanf(host, "%d.%d.%d.%d", &ip[0], &ip[1], &ip[2], &ip[3])
	if err != nil || n != 4 {
		return [4]byte{}, fmt.Errorf("invalid IP address: %s", host)
	}
	
	return ip, nil
}

// getLocalAddr gets the local address of a connected socket
func getLocalAddr(fd int) (string, error) {
	sa, err := syscall.Getsockname(fd)
	if err != nil {
		return "", err
	}
	return formatSockaddr(sa), nil
}

// FD_SET sets a bit in the FdSet
func FD_SET(fd int, set *syscall.FdSet) {
	set.Bits[fd/64] |= 1 << (uint(fd) % 64)
}

// FD_ISSET checks if a bit is set in the FdSet
func FD_ISSET(fd int, set *syscall.FdSet) bool {
	return (set.Bits[fd/64] & (1 << (uint(fd) % 64))) != 0
}

// FD_ZERO clears an FdSet
func FD_ZERO(set *syscall.FdSet) {
	for i := range set.Bits {
		set.Bits[i] = 0
	}
}