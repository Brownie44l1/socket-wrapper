//go:build linux
// +build linux

package net

import (
	"errors"
	"fmt"
	"syscall"
)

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
		localAddr:  address,
		closeChan:  make(chan struct{}),
	}, nil
}