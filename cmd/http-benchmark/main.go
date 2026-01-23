//go:build linux
// +build linux

package main

import (
	"flag"
	"fmt"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// HTTP benchmark tool
func main() {
	host := flag.String("host", "127.0.0.1", "Server host")
	port := flag.Int("port", 8080, "Server port")
	connections := flag.Int("connections", 100, "Number of concurrent connections")
	duration := flag.Int("duration", 10, "Test duration in seconds")
	path := flag.String("path", "/", "HTTP path to request")
	keepalive := flag.Bool("keepalive", true, "Use HTTP keep-alive")
	flag.Parse()

	fmt.Printf("HTTP Server Benchmark Tool\n")
	fmt.Printf("==========================\n")
	fmt.Printf("Target: http://%s:%d%s\n", *host, *port, *path)
	fmt.Printf("Connections: %d\n", *connections)
	fmt.Printf("Duration: %ds\n", *duration)
	fmt.Printf("Keep-Alive: %v\n\n", *keepalive)

	// Test connection first
	fmt.Printf("Testing connection to %s:%d...\n", *host, *port)
	if !testHTTPConnection(*host, *port, *path) {
		fmt.Printf("\n❌ ERROR: Cannot connect to HTTP server at %s:%d\n", *host, *port)
		fmt.Printf("\nMake sure the HTTP server is running:\n")
		fmt.Printf("  ./bin/http-server -port %d\n\n", *port)
		return
	}
	fmt.Printf("✅ HTTP server responding!\n\n")

	var (
		totalRequests atomic.Int64
		totalBytes    atomic.Int64
		totalErrors   atomic.Int64
		status2xx     atomic.Int64
		status4xx     atomic.Int64
		status5xx     atomic.Int64
	)

	startTime := time.Now()
	stopTime := startTime.Add(time.Duration(*duration) * time.Second)

	var wg sync.WaitGroup

	fmt.Printf("Starting HTTP benchmark...\n\n")

	connectionHeader := "Connection: close\r\n"
	if *keepalive {
		connectionHeader = "Connection: keep-alive\r\n"
	}

	// Launch concurrent workers
	for i := 0; i < *connections; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()

			for time.Now().Before(stopTime) {
				// Create new connection for each request (or reuse if keep-alive)
				fd, err := connectToServer(*host, *port)
				if err != nil {
					totalErrors.Add(1)
					time.Sleep(100 * time.Millisecond)
					continue
				}

				// Build HTTP request
				request := fmt.Sprintf("GET %s HTTP/1.1\r\n", *path)
				request += fmt.Sprintf("Host: %s:%d\r\n", *host, *port)
				request += "User-Agent: http-benchmark/1.0\r\n"
				request += connectionHeader
				request += "\r\n"

				// Send request
				_, err = syscall.Write(fd, []byte(request))
				if err != nil {
					syscall.Close(fd)
					totalErrors.Add(1)
					continue
				}

				// Read response
				respBuf := make([]byte, 4096)
				totalRead := 0
				for totalRead < len(respBuf) {
					n, err := syscall.Read(fd, respBuf[totalRead:])
					if err != nil {
						break
					}
					totalRead += n

					// Check if we got the full response headers
					if totalRead > 4 && string(respBuf[totalRead-4:totalRead]) == "\r\n\r\n" {
						break
					}
				}

				syscall.Close(fd)

				if totalRead > 0 {
					totalRequests.Add(1)
					totalBytes.Add(int64(len(request) + totalRead))

					// Parse status code
					response := string(respBuf[:totalRead])
					if len(response) > 12 {
						statusCode := response[9:12]
						switch statusCode[0] {
						case '2':
							status2xx.Add(1)
						case '4':
							status4xx.Add(1)
						case '5':
							status5xx.Add(1)
						}
					}
				} else {
					totalErrors.Add(1)
				}
			}
		}(i)
	}

	// Progress indicator
	go func() {
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			if time.Now().After(stopTime) {
				break
			}
			elapsed := time.Since(startTime).Seconds()
			rps := float64(totalRequests.Load()) / elapsed
			fmt.Printf("Progress: %.0fs | Requests: %d | RPS: %.0f\r",
				elapsed, totalRequests.Load(), rps)
		}
	}()

	// Wait for all workers to finish
	wg.Wait()

	elapsed := time.Since(startTime)
	requests := totalRequests.Load()
	bytes := totalBytes.Load()
	errors := totalErrors.Load()

	fmt.Printf("\n\n=== HTTP Benchmark Results ===\n")
	fmt.Printf("Total Requests: %d\n", requests)
	fmt.Printf("  2xx responses: %d\n", status2xx.Load())
	fmt.Printf("  4xx responses: %d\n", status4xx.Load())
	fmt.Printf("  5xx responses: %d\n", status5xx.Load())
	fmt.Printf("Total Errors: %d\n", errors)
	fmt.Printf("Total Bytes: %d (%.2f MB)\n", bytes, float64(bytes)/(1024*1024))
	fmt.Printf("Duration: %.2fs\n", elapsed.Seconds())
	if requests > 0 {
		fmt.Printf("Requests/sec: %.2f\n", float64(requests)/elapsed.Seconds())
		fmt.Printf("Throughput: %.2f MB/s\n", float64(bytes)/(1024*1024)/elapsed.Seconds())
		fmt.Printf("Average Latency: %.2f ms\n", elapsed.Seconds()*1000/float64(requests))
	}
	fmt.Printf("Success Rate: %.2f%%\n",
		float64(requests)/float64(requests+errors)*100)
}

func connectToServer(host string, port int) (int, error) {
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	if err != nil {
		return -1, err
	}

	// Set timeout
	tv := syscall.NsecToTimeval(5 * time.Second.Nanoseconds())
	syscall.SetsockoptTimeval(fd, syscall.SOL_SOCKET, syscall.SO_RCVTIMEO, &tv)
	syscall.SetsockoptTimeval(fd, syscall.SOL_SOCKET, syscall.SO_SNDTIMEO, &tv)

	ip := parseIPv4(host)
	addr := &syscall.SockaddrInet4{
		Port: port,
		Addr: ip,
	}

	if err := syscall.Connect(fd, addr); err != nil {
		syscall.Close(fd)
		return -1, err
	}

	return fd, nil
}

func testHTTPConnection(host string, port int, path string) bool {
	fd, err := connectToServer(host, port)
	if err != nil {
		return false
	}
	defer syscall.Close(fd)

	request := fmt.Sprintf("GET %s HTTP/1.1\r\nHost: %s:%d\r\nConnection: close\r\n\r\n",
		path, host, port)

	_, err = syscall.Write(fd, []byte(request))
	if err != nil {
		return false
	}

	buf := make([]byte, 1024)
	n, err := syscall.Read(fd, buf)
	if err != nil || n < 12 {
		return false
	}

	// Check for HTTP response
	return string(buf[:8]) == "HTTP/1.1"
}

func parseIPv4(ip string) [4]byte {
	var result [4]byte
	if ip == "localhost" {
		return [4]byte{127, 0, 0, 1}
	}
	fmt.Sscanf(ip, "%d.%d.%d.%d", &result[0], &result[1], &result[2], &result[3])
	return result
}