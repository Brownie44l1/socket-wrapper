package main

import (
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

	time.Sleep(100 * time.Millisecond)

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
