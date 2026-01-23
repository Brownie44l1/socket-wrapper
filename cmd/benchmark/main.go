//go:build linux
// +build linux

package main

import (
	"flag"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// Simple benchmarking tool to test the server
func main() {
	host := flag.String("host", "127.0.0.1", "Server host")
	port := flag.Int("port", 8080, "Server port")
	connections := flag.Int("connections", 100, "Number of concurrent connections")
	duration := flag.Int("duration", 10, "Test duration in seconds")
	messageSize := flag.Int("size", 1024, "Message size in bytes")
	flag.Parse()

	fmt.Printf("Benchmarking %s:%d\n", *host, *port)
	fmt.Printf("Connections: %d, Duration: %ds, Message Size: %d bytes\n\n",
		*connections, *duration, *messageSize)

	var (
		totalRequests atomic.Int64
		totalBytes    atomic.Int64
		totalErrors   atomic.Int64
	)

	startTime := time.Now()
	stopTime := startTime.Add(time.Duration(*duration) * time.Second)

	var wg sync.WaitGroup

	// Launch concurrent connections
	for i := 0; i < *connections; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()

			// Connect to server
			fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
			if err != nil {
				fmt.Printf("Socket creation failed: %v\n", err)
				totalErrors.Add(1)
				return
			}
			defer syscall.Close(fd)

			// Parse IP address
			ip := parseIPv4(*host)
			addr := &syscall.SockaddrInet4{
				Port: *port,
				Addr: ip,
			}

			if err := syscall.Connect(fd, addr); err != nil {
				fmt.Printf("Connection failed: %v\n", err)
				totalErrors.Add(1)
				return
			}

			// Prepare message
			message := make([]byte, *messageSize)
			for i := range message {
				message[i] = byte('A' + (i % 26))
			}

			recvBuf := make([]byte, *messageSize)

			// Send/receive loop
			for time.Now().Before(stopTime) {
				// Write
				n, err := syscall.Write(fd, message)
				if err != nil {
					totalErrors.Add(1)
					break
				}

				// Read echo
				totalRead := 0
				for totalRead < n {
					nr, err := syscall.Read(fd, recvBuf[totalRead:])
					if err != nil {
						if err == io.EOF {
							break
						}
						totalErrors.Add(1)
						break
					}
					totalRead += nr
				}

				if totalRead == n {
					totalRequests.Add(1)
					totalBytes.Add(int64(n * 2)) // sent + received
				}
			}
		}(i)
	}

	// Wait for all workers to finish
	wg.Wait()

	elapsed := time.Since(startTime)
	requests := totalRequests.Load()
	bytes := totalBytes.Load()
	errors := totalErrors.Load()

	fmt.Println("\n=== Benchmark Results ===")
	fmt.Printf("Total Requests: %d\n", requests)
	fmt.Printf("Total Bytes: %d (%.2f MB)\n", bytes, float64(bytes)/(1024*1024))
	fmt.Printf("Total Errors: %d\n", errors)
	fmt.Printf("Duration: %.2fs\n", elapsed.Seconds())
	fmt.Printf("Requests/sec: %.2f\n", float64(requests)/elapsed.Seconds())
	fmt.Printf("Throughput: %.2f MB/s\n", float64(bytes)/(1024*1024)/elapsed.Seconds())
	fmt.Printf("Average Latency: %.2f ms\n",
		elapsed.Seconds()*1000/float64(requests))
}

func parseIPv4(ip string) [4]byte {
	var result [4]byte
	fmt.Sscanf(ip, "%d.%d.%d.%d", &result[0], &result[1], &result[2], &result[3])
	return result
}