//go:build linux
// +build linux

package main

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	net "github.com/Brownie44l1/socket-wrapper"
)

// Simple HTTP/1.1 server built on top of our network library
func main() {
	port := flag.Int("port", 8080, "Port to listen on")
	debug := flag.Bool("debug", false, "Enable debug logging")
	flag.Parse()

	logLevel := net.InfoLevel
	if *debug {
		logLevel = net.DebugLevel
	}
	logger := net.NewSimpleLogger(logLevel)

	// Configure for HTTP workload
	cfg := net.DefaultConfig().
		WithPort(*port).
		WithLogger(logger).
		WithDeferAccept(1 * time.Second). // Wait for HTTP request before waking up
		WithMaxConns(10000)               // Limit concurrent connections

	logger.Info("starting HTTP server", "port", *port)

	listener, err := net.Listen(cfg)
	if err != nil {
		logger.Error("failed to create listener", "error", err)
		os.Exit(1)
	}

	logger.Info("HTTP server listening", "addr", listener.Addr())

	// Graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				if err == net.ErrListenerClosed {
					return
				}
				logger.Error("accept failed", "error", err)
				continue
			}

			go handleHTTPConnection(conn, logger)
		}
	}()

	// Stats ticker
	statsTicker := time.NewTicker(10 * time.Second)
	defer statsTicker.Stop()

	go func() {
		for range statsTicker.C {
			stats := listener.Stats()
			logger.Info("server stats",
				"active", stats.ActiveConns,
				"total_accepted", stats.TotalAccepted,
				"req_per_sec", float64(stats.TotalAccepted)/10.0,
			)
		}
	}()

	<-sigChan
	logger.Info("shutting down HTTP server")
	listener.GracefulShutdown(30 * time.Second)
	logger.Info("HTTP server stopped")
}

func handleHTTPConnection(conn net.Conn, logger net.Logger) {
	defer conn.Close()

	// Set read timeout for request
	conn.SetReadDeadline(time.Now().Add(10 * time.Second))

	reader := bufio.NewReader(conn)

	for {
		// Read request line
		requestLine, err := reader.ReadString('\n')
		if err != nil {
			if err == io.EOF {
				return
			}
			logger.Error("failed to read request line", "error", err)
			return
		}

		// Parse HTTP request line
		parts := strings.Fields(requestLine)
		if len(parts) < 3 {
			sendHTTPResponse(conn, 400, "Bad Request", "Invalid HTTP request")
			return
		}

		method := parts[0]
		path := parts[1]
		httpVersion := parts[2]

		logger.Debug("HTTP request",
			"method", method,
			"path", path,
			"version", httpVersion,
			"remote", conn.RemoteAddr(),
		)

		// Read headers
		headers := make(map[string]string)
		for {
			line, err := reader.ReadString('\n')
			if err != nil {
				logger.Error("failed to read header", "error", err)
				return
			}

			line = strings.TrimSpace(line)
			if line == "" {
				// End of headers
				break
			}

			parts := strings.SplitN(line, ":", 2)
			if len(parts) == 2 {
				headers[strings.TrimSpace(parts[0])] = strings.TrimSpace(parts[1])
			}
		}

		// Handle request based on path
		switch path {
		case "/":
			sendHTTPResponse(conn, 200, "OK", `
<!DOCTYPE html>
<html>
<head><title>Custom Network Server</title></head>
<body>
	<h1>Hello from Custom Network Server!</h1>
	<p>This HTTP server is built on raw Linux syscalls.</p>
	<p>Try these endpoints:</p>
	<ul>
		<li><a href="/hello">/hello</a> - Simple greeting</li>
		<li><a href="/time">/time</a> - Current server time</li>
		<li><a href="/stats">/stats</a> - Server statistics</li>
	</ul>
</body>
</html>`)

		case "/hello":
			sendHTTPResponse(conn, 200, "OK", "Hello, World!")

		case "/time":
			currentTime := time.Now().Format(time.RFC3339)
			sendHTTPResponse(conn, 200, "OK", fmt.Sprintf("Server time: %s", currentTime))

		case "/stats":
			// This is a simplified version - in real code you'd get actual stats
			sendHTTPResponse(conn, 200, "OK", fmt.Sprintf(`
Server Statistics:
- Remote Address: %s
- Local Address: %s
- Connection established: %s
`, conn.RemoteAddr(), conn.LocalAddr(), time.Now().Format(time.RFC3339)))

		default:
			sendHTTPResponse(conn, 404, "Not Found", fmt.Sprintf("Path '%s' not found", path))
		}

		// Check Connection header
		connectionHeader := strings.ToLower(headers["Connection"])
		if connectionHeader == "close" || httpVersion == "HTTP/1.0" {
			// Close connection
			return
		}

		// Keep-alive: continue reading requests
		conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	}
}

func sendHTTPResponse(conn net.Conn, statusCode int, statusText, body string) {
	conn.SetWriteDeadline(time.Now().Add(5 * time.Second))

	response := fmt.Sprintf("HTTP/1.1 %d %s\r\n", statusCode, statusText)
	response += "Server: CustomNetServer/1.0\r\n"
	response += "Content-Type: text/html; charset=utf-8\r\n"
	response += fmt.Sprintf("Content-Length: %d\r\n", len(body))
	response += "Connection: keep-alive\r\n"
	response += fmt.Sprintf("Date: %s\r\n", time.Now().UTC().Format(time.RFC1123))
	response += "\r\n"
	response += body

	conn.Write([]byte(response))
}
