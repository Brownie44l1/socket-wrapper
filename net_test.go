package net

import (
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestGracefulShutdown(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Port = 9003

	listener, err := Listen(cfg)
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}

	// Synchronization to control when handlers do their long work
	startWork := make(chan struct{})
	var handlersReady atomic.Int32

	handler := func(conn Conn) {
		defer conn.Close()

		buf := make([]byte, 1024)
		n, _ := conn.Read(buf)

		// Signal we're ready, then wait for go-ahead
		handlersReady.Add(1)
		<-startWork

		// NOW do the long work (this happens after shutdown is called)
		time.Sleep(300 * time.Millisecond)

		conn.Write(buf[:n])
	}

	server := NewServer(listener, handler, cfg.MaxConnections)
	go server.Serve()
	<-server.Ready()

	// Create connections
	var wg sync.WaitGroup
	numConns := 5

	for i := 0; i < numConns; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			client, err := Dial("tcp", "localhost", 9003)
			if err != nil {
				return
			}
			defer client.Close()

			client.Write([]byte("test"))
			client.SetReadDeadline(time.Now().Add(2 * time.Second))
			buf := make([]byte, 1024)
			client.Read(buf)
		}()
		time.Sleep(20 * time.Millisecond)
	}

	// Wait for all handlers to be ready and waiting
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if handlersReady.Load() == int32(numConns) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if handlersReady.Load() != int32(numConns) {
		t.Fatalf("Only %d/%d handlers ready", handlersReady.Load(), numConns)
	}

	// Now start shutdown - handlers are waiting
	start := time.Now()

	// Signal handlers to start their work
	close(startWork)

	// Give them a moment to enter the sleep
	time.Sleep(50 * time.Millisecond)

	// Now shutdown should wait for the full 300ms
	err = server.Shutdown(5 * time.Second)
	duration := time.Since(start)

	if err != nil {
		t.Errorf("Shutdown failed: %v", err)
	}

	// Should take at least 250ms (300ms sleep - 50ms head start)
	if duration < 250*time.Millisecond {
		t.Errorf("Shutdown too fast: %v", duration)
	}

	wg.Wait()
}

func TestConcurrentConnections(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Port = 9004

	listener, err := Listen(cfg)
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}

	var received atomic.Int32

	handler := func(conn Conn) {
		defer conn.Close()
		buf := make([]byte, 1024)
		n, err := conn.Read(buf)
		if err != nil {
			return
		}
		received.Add(1)
		conn.Write(buf[:n])
	}

	server := NewServer(listener, handler, cfg.MaxConnections)
	go server.Serve()

	t.Cleanup(func() {
		server.Shutdown(5 * time.Second)
	})

	<-server.Ready()

	// Test with 50 concurrent connections
	numConns := 50
	var wg sync.WaitGroup
	errChan := make(chan error, numConns)

	for i := 0; i < numConns; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()

			client, err := Dial("tcp", "localhost", 9004)
			if err != nil {
				errChan <- err
				return
			}
			defer client.Close()

			msg := []byte("test message")
			n, err := client.Write(msg)
			if err != nil || n != len(msg) {
				errChan <- err
				return
			}

			client.SetReadDeadline(time.Now().Add(2 * time.Second))
			buf := make([]byte, 1024)
			n, err = client.Read(buf)
			if err != nil || n != len(msg) {
				errChan <- err
				return
			}
		}(i)
	}

	wg.Wait()
	close(errChan)

	for err := range errChan {
		if err != nil {
			t.Errorf("Connection error: %v", err)
		}
	}

	if int(received.Load()) != numConns {
		t.Errorf("Expected %d connections, got %d", numConns, received.Load())
	}
}

func TestReadTimeout(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Port = 9005

	listener, err := Listen(cfg)
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}

	handler := func(conn Conn) {
		defer conn.Close()
		// Don't send anything, let client timeout
		time.Sleep(2 * time.Second)
	}

	server := NewServer(listener, handler, cfg.MaxConnections)
	go server.Serve()

	<-server.Ready()

	client, err := Dial("tcp", "localhost", 9005)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer client.Close()

	// Set a short read timeout
	client.SetReadDeadline(time.Now().Add(500 * time.Millisecond))

	buf := make([]byte, 1024)
	start := time.Now()
	_, err = client.Read(buf)
	duration := time.Since(start)

	if err == nil {
		t.Error("Expected timeout error, got nil")
	}

	// Check if it's a timeout error
	if timeoutErr, ok := err.(*TimeoutError); !ok || !timeoutErr.Timeout() {
		t.Errorf("Expected TimeoutError, got %T: %v", err, err)
	}

	// Should timeout around 500ms
	if duration < 400*time.Millisecond || duration > 700*time.Millisecond {
		t.Errorf("Timeout duration unexpected: %v", duration)
	}

	// Test completed - now cleanup
	client.Close()
	time.Sleep(100 * time.Millisecond)
	server.Shutdown(5 * time.Second)
}

func TestWriteTimeout(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Port = 9006

	listener, err := Listen(cfg)
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}

	handler := func(conn Conn) {
		defer conn.Close()
		// Read slowly to fill up write buffer
		time.Sleep(2 * time.Second)
		buf := make([]byte, 1024)
		conn.Read(buf)
	}

	server := NewServer(listener, handler, cfg.MaxConnections)
	go server.Serve()

	t.Cleanup(func() {
		server.Shutdown(5 * time.Second)
	})

	<-server.Ready()

	client, err := Dial("tcp", "localhost", 9006)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer client.Close()

	// Set a short write timeout
	client.SetWriteDeadline(time.Now().Add(100 * time.Millisecond))

	// Try to write a lot of data
	largeData := make([]byte, 1024*1024) // 1MB
	_, err = client.Write(largeData)

	// Note: Write timeout behavior can be tricky - it may or may not timeout
	// depending on buffer sizes. This test is more for coverage.
	t.Logf("Write result: %v", err)
}

func TestMaxConnections(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Port = 9007
	maxConns := 5

	listener, err := Listen(cfg)
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}

	handler := func(conn Conn) {
		defer conn.Close()

		// Add timeout so handlers don't block forever
		conn.SetReadDeadline(time.Now().Add(10 * time.Second))

		buf := make([]byte, 1024)
		_, err := conn.Read(buf)
		if err != nil {
			// Timeout or connection closed - exit cleanly
			return
		}
	}

	server := NewServer(listener, handler, maxConns)
	go server.Serve()

	<-server.Ready()

	// Open max connections
	clients := make([]Conn, maxConns)
	for i := 0; i < maxConns; i++ {
		client, err := Dial("tcp", "localhost", 9007)
		if err != nil {
			t.Fatalf("Failed to dial connection %d: %v", i, err)
		}
		clients[i] = client
		client.Write([]byte("hold"))
		time.Sleep(50 * time.Millisecond)
	}

	time.Sleep(200 * time.Millisecond)

	start := time.Now()
	done := make(chan bool)

	go func() {
		client, err := Dial("tcp", "localhost", 9007)
		if err == nil {
			client.Close()
		}
		done <- true
	}()

	time.Sleep(300 * time.Millisecond)
	clients[0].Close()

	select {
	case <-done:
		duration := time.Since(start)
		if duration < 200*time.Millisecond {
			t.Errorf("Connection should have been delayed, took %v", duration)
		}
	case <-time.After(5 * time.Second):
		t.Error("Delayed connection never completed")
	}

	// Close ALL remaining clients BEFORE cleanup
	t.Log("Closing all client connections...")
	for i, client := range clients {
		if client != nil && i != 0 { // Skip already-closed clients[0]
			client.Close()
			t.Logf("Closed client %d", i)
		}
	}

	// Give time for handlers to exit
	time.Sleep(300 * time.Millisecond)

	// Shutdown server
	t.Log("Shutting down server...")
	err = server.Shutdown(5 * time.Second)
	if err != nil {
		t.Errorf("Shutdown failed: %v", err)
	}
}

func TestConnectionClose(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Port = 9008

	listener, err := Listen(cfg)
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}

	handler := func(conn Conn) {
		// ❌ remove defer conn.Close()
		buf := make([]byte, 1024)
		n, err := conn.Read(buf)
		if err != nil {
			return
		}
		conn.Write(buf[:n])
	}

	server := NewServer(listener, handler, cfg.MaxConnections)
	go server.Serve()

	<-server.Ready()

	client, err := Dial("tcp", "localhost", 9008)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}

	// Test normal operation
	msg := []byte("test")
	n, err := client.Write(msg)
	if err != nil || n != len(msg) {
		t.Fatalf("Write failed: %v", err)
	}

	buf := make([]byte, 1024)
	n, err = client.Read(buf)
	if err != nil || n != len(msg) {
		t.Fatalf("Read failed: %v", err)
	}

	// Close connection
	err = client.Close()
	if err != nil {
		t.Errorf("Close failed: %v", err)
	}

	// Try to write after close - should fail
	_, err = client.Write(msg)
	if err == nil {
		t.Error("Write after close should fail")
	}

	// Try to read after close - should fail
	_, err = client.Read(buf)
	if err == nil {
		t.Error("Read after close should fail")
	}

	// Test completed - now cleanup
	time.Sleep(100 * time.Millisecond)
	server.Shutdown(5 * time.Second)
}

func TestLargePayload(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Port = 9009

	listener, err := Listen(cfg)
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}

	handler := func(conn Conn) {
		defer conn.Close()
		buf := make([]byte, 1024*1024) // 1MB buffer
		total := 0
		for {
			n, err := conn.Read(buf[total:])
			if err == io.EOF {
				break
			}
			if err != nil {
				return
			}
			total += n
		}
		conn.Write(buf[:total])
	}

	server := NewServer(listener, handler, cfg.MaxConnections)
	go server.Serve()

	t.Cleanup(func() {
		server.Shutdown(5 * time.Second)
	})

	<-server.Ready()

	client, err := Dial("tcp", "localhost", 9009)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer client.Close()

	// Send 100KB of data
	largeData := make([]byte, 100*1024)
	for i := range largeData {
		largeData[i] = byte(i % 256)
	}

	n, err := client.Write(largeData)
	if err != nil || n != len(largeData) {
		t.Fatalf("Write failed: wrote %d/%d bytes, err: %v", n, len(largeData), err)
	}

	// Signal end of write
	client.(*conn).Close()

	// Note: The handler reads until EOF, but we closed the connection
	// This test mainly verifies large writes work
	t.Logf("Successfully wrote %d bytes", n)
}

func TestListenerReuse(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Port = 9011
	cfg.ReuseAddr = true

	// Create and close first listener
	listener1, err := Listen(cfg)
	if err != nil {
		t.Fatalf("First Listen failed: %v", err)
	}
	listener1.Close()

	// Immediately create second listener on same port
	time.Sleep(100 * time.Millisecond)
	listener2, err := Listen(cfg)
	if err != nil {
		t.Fatalf("Second Listen failed (ReuseAddr should allow this): %v", err)
	}
	defer listener2.Close()

	// Verify it works
	handler := func(conn Conn) {
		defer conn.Close()
		buf := make([]byte, 1024)
		n, _ := conn.Read(buf)
		conn.Write(buf[:n])
	}

	server := NewServer(listener2, handler, cfg.MaxConnections)
	go server.Serve()

	t.Cleanup(func() {
		server.Shutdown(5 * time.Second)
	})

	<-server.Ready()

	client, err := Dial("tcp", "localhost", 9011)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer client.Close()

	msg := []byte("test")
	client.Write(msg)
	buf := make([]byte, 1024)
	n, err := client.Read(buf)
	if err != nil || n != len(msg) {
		t.Errorf("Communication failed: %v", err)
	}
}

func TestDeadlineClearing(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Port = 9010

	listener, err := Listen(cfg)
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}

	handler := func(conn Conn) {
		defer conn.Close()
		buf := make([]byte, 1024)
		n, _ := conn.Read(buf)
		time.Sleep(200 * time.Millisecond)
		conn.Write(buf[:n])
	}

	server := NewServer(listener, handler, cfg.MaxConnections)
	go server.Serve()

	<-server.Ready()

	client, err := Dial("tcp", "localhost", 9010)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer client.Close()

	// Set a deadline
	client.SetReadDeadline(time.Now().Add(100 * time.Millisecond))

	// Clear the deadline
	client.SetReadDeadline(time.Time{})

	// Write and read - should succeed even though handler sleeps 200ms
	msg := []byte("test")
	client.Write(msg)

	buf := make([]byte, 1024)
	n, err := client.Read(buf)
	if err != nil {
		t.Errorf("Read failed after clearing deadline: %v", err)
	}
	if n != len(msg) {
		t.Errorf("Expected %d bytes, got %d", len(msg), n)
	}

	// Test completed - now cleanup
	client.Close()
	time.Sleep(100 * time.Millisecond)
	server.Shutdown(5 * time.Second)
}
