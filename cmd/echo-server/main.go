//go:build linux
// +build linux

package main

import (
	"flag"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	net "github.com/Brownie44l1/socket-wrapper" 
)

func main() {
	// Parse command line flags
	port := flag.Int("port", 8080, "Port to listen on")
	maxConns := flag.Int("max-conns", 0, "Maximum concurrent connections (0 = unlimited)")
	workers := flag.Int("workers", 1, "Number of worker processes (SO_REUSEPORT)")
	debug := flag.Bool("debug", false, "Enable debug logging")
	flag.Parse()

	// Create logger
	logLevel := net.InfoLevel
	if *debug {
		logLevel = net.DebugLevel
	}
	logger := net.NewSimpleLogger(logLevel)

	// Create configuration
	cfg := net.DefaultConfig().
		WithPort(*port).
		WithMaxConns(*maxConns).
		WithLogger(logger).
		WithReusePort(*workers > 1)

	logger.Info("starting server",
		"port", *port,
		"max_conns", *maxConns,
		"workers", *workers,
		"reuseport", *workers > 1,
	)

	// Create listener
	listener, err := net.Listen(cfg)
	if err != nil {
		logger.Error("failed to create listener", "error", err)
		os.Exit(1)
	}

	logger.Info("listener created", "addr", listener.Addr())

	// Handle graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Start accept loop in goroutine
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				if err == net.ErrListenerClosed {
					logger.Info("listener closed, stopping accept loop")
					return
				}
				logger.Error("accept failed", "error", err)
				continue
			}

			// Handle connection in goroutine
			go handleConnection(conn, logger)
		}
	}()

	// Print stats periodically
	statsTicker := time.NewTicker(10 * time.Second)
	defer statsTicker.Stop()

	go func() {
		for range statsTicker.C {
			stats := listener.Stats()
			logger.Info("listener stats",
				"active", stats.ActiveConns,
				"total_accepted", stats.TotalAccepted,
				"total_rejected", stats.TotalRejected,
				"total_errors", stats.TotalErrors,
			)
		}
	}()

	// Wait for shutdown signal
	sig := <-sigChan
	logger.Info("received signal, initiating graceful shutdown", "signal", sig)

	// Graceful shutdown with 30 second timeout
	if err := listener.GracefulShutdown(30 * time.Second); err != nil {
		logger.Error("graceful shutdown failed", "error", err)
		os.Exit(1)
	}

	logger.Info("server shutdown complete")
}

func handleConnection(conn net.Conn, logger net.Logger) {
	defer conn.Close()

	logger.Debug("connection established",
		"remote", conn.RemoteAddr(),
		"local", conn.LocalAddr(),
	)

	// Set read deadline
	conn.SetReadDeadline(time.Now().Add(30 * time.Second))

	// Echo server: read and write back
	buf := make([]byte, 4096)
	for {
		n, err := conn.Read(buf)
		if err != nil {
			if err == io.EOF {
				logger.Debug("connection closed by peer", "remote", conn.RemoteAddr())
			} else {
				logger.Error("read error", "error", err, "remote", conn.RemoteAddr())
			}
			return
		}

		// Reset read deadline on successful read
		conn.SetReadDeadline(time.Now().Add(30 * time.Second))

		// Echo back
		_, err = conn.Write(buf[:n])
		if err != nil {
			logger.Error("write error", "error", err, "remote", conn.RemoteAddr())
			return
		}
	}
}
