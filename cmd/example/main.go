// +build linux

package main

import (
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	net "github.com/Brownie44l1/socket-wrapper"
)

func main() {
	cfg := net.DefaultConfig()
	cfg.Port = 8080

	listener, err := net.Listen(cfg)
	if err != nil {
		log.Fatalf("Failed to create listener: %v", err)
	}

	handler := func(conn net.Conn) {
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

	server := net.NewServer(listener, handler, cfg.MaxConnections)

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