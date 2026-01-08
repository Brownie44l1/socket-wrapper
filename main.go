package main

import (
	"errors"
	"fmt"
	"syscall"
)

type Listener interface {
	Accept() (Conn, error)
	Close() error 
}

type Conn interface {
	Read(b []byte) (n int, err error)
	Write(b []byte) (n int, err error)
	Close() error
}

type conn struct {
	fd int
}

type listener struct {
	fd int
}

func Listen(network string, port int) (Listener, error) {
	if network != "tcp" {
		return nil, errors.New("unsupported network")
	}

	// Create socket
	fd, err := syscall.Socket(syscall.AF_INET6, syscall.SOCK_STREAM, syscall.IPPROTO_TCP)
	if err != nil {
		return nil, fmt.Errorf("socket failed: %v", err)
	}

	// If anything fails, clean up the socket
	cleanup := func() {
		syscall.Close(fd)
	}

	// Enable dual stack (IPv4 + IPv6)
	if err := syscall.SetsockoptInt(fd, syscall.IPPROTO_IPV6, syscall.IPV6_V6ONLY, 0); err != nil {
		cleanup()
		return nil, fmt.Errorf("setsockopt failed: %v", err)
	}

	// Allow address reuse
	if err := syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1); err != nil {
		cleanup()
		return nil, fmt.Errorf("setsockopt SO_REUSEADDR failed: %v", err)
	}

	// Bind to all interfaces on specified port
	addr := &syscall.SockaddrInet6{
		Port: port,
		Addr: [16]byte{}, // :: (all interfaces)
	}

	if err := syscall.Bind(fd, addr); err != nil {
		cleanup()
		return nil, fmt.Errorf("bind failed: %v", err)
	}

	// Start listening
	if err := syscall.Listen(fd, 128); err != nil {
		cleanup()
		return nil, fmt.Errorf("listen failed: %v", err)
	}

	return &listener{fd: fd}, nil
}

func (l *listener) Accept() (Conn, error) {
	fd, _, err := syscall.Accept(l.fd)
	if err != nil {
		return nil, fmt.Errorf("accept failed: %v", err)
	}
	return &conn{fd: fd}, nil
}

func (l *listener) Close() error {
	return syscall.Close(l.fd)
}

func (c *conn) Read(b []byte) (n int, err error) {
	n, err = syscall.Read(c.fd, b)
	if err != nil {
		return 0, fmt.Errorf("read failed: %v", err)
	}
	return n, nil
}

func (c *conn) Write(b []byte) (n int, err error) {
	n, err = syscall.Write(c.fd, b)
	if err != nil {
		return 0, fmt.Errorf("write failed: %v", err)
	}
	return n, nil
}

func (c *conn) Close() error {
	return syscall.Close(c.fd)
}

func main() {
	// Create listener
	listener, err := Listen("tcp", 8080)
	if err != nil {
		panic(err)
	}
	defer listener.Close()

	fmt.Println("Server listening on :8080")
	fmt.Println("Test with: curl http://localhost:8080")

	for {
		// Accept connection
		conn, err := listener.Accept()
		if err != nil {
			fmt.Printf("Accept error: %v\n", err)
			continue
		}

		// Handle in goroutine
		go handleConnection(conn)
	}
}

func handleConnection(conn Conn) {
	defer conn.Close()

	// Read request
	buffer := make([]byte, 4096)
	n, err := conn.Read(buffer)
	if err != nil {
		fmt.Printf("Read error: %v\n", err)
		return
	}

	request := string(buffer[:n])
	fmt.Printf("Received %d bytes:\n%s\n", n, request)

	// Parse request line
	var method, path string
	fmt.Sscanf(request, "%s %s", &method, &path)

	// Build response
	var body string
	if path == "/" {
		body = "Hello from custom net package!"
	} else if path == "/about" {
		body = "Built with raw syscalls - zero net package!"
	} else {
		body = "404 Not Found"
	}

	response := fmt.Sprintf(
		"HTTP/1.1 200 OK\r\n"+
			"Content-Type: text/plain\r\n"+
			"Content-Length: %d\r\n"+
			"Connection: close\r\n"+
			"\r\n"+
			"%s",
		len(body), body,
	)

	// Write response
	_, err = conn.Write([]byte(response))
	if err != nil {
		fmt.Printf("Write error: %v\n", err)
	}
}