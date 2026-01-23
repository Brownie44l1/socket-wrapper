# Production-Grade TCP Network Library for Go

A high-performance, Linux-native TCP networking library built directly on syscalls for educational purposes and deep understanding of network programming fundamentals.

[![Go Version](https://img.shields.io/badge/Go-1.21+-00ADD8?style=flat&logo=go)](https://go.dev/)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Platform](https://img.shields.io/badge/platform-linux-lightgrey.svg)](https://www.kernel.org/)

---

## 🎯 Project Overview

This library implements a production-ready TCP server using raw Linux syscalls, demonstrating how modern network servers work under the hood. It's designed as both a learning resource and a functional foundation for building custom network protocols.

### Why This Exists

Most developers use high-level networking libraries without understanding how they work. This project teaches you:

- **How TCP networking works** at the syscall level
- **Why epoll is critical** for high-performance servers
- **How to tune TCP options** for different workloads
- **Production patterns** for connection management and graceful shutdown

### Who Is This For?

- **Students** learning network programming
- **Engineers** wanting to understand networking internals
- **Interviewers** preparing for system design questions
- **Developers** building custom protocols or high-performance servers

---

## ✨ Features

### Core Capabilities

- ✅ **Epoll-based event loop** - Scalable to 10,000+ concurrent connections
- ✅ **Production-grade error handling** - EINTR, EAGAIN, EMFILE, etc.
- ✅ **Graceful shutdown** - Drain connections before exit
- ✅ **Connection tracking** - Real-time metrics and limits
- ✅ **Context support** - Modern Go cancellation patterns
- ✅ **Comprehensive testing** - Full test suite included
- ✅ **Advanced TCP options** - TCP_DEFER_ACCEPT, TCP_FASTOPEN, SO_REUSEPORT

### What Makes It Production-Ready?

| Feature | Status | Why It Matters |
|---------|--------|----------------|
| Epoll event loop | ✅ | O(1) scaling vs O(n) for select/poll |
| Connection limits | ✅ | Prevent resource exhaustion |
| Graceful shutdown | ✅ | Don't kill active requests |
| Thread-safe | ✅ | Safe concurrent access |
| Observable | ✅ | Metrics for monitoring |
| IPv6 dual-stack | ✅ | Handle both IPv4 and IPv6 |
| Comprehensive tests | ✅ | Confidence in production |

---

## 🚀 Quick Start

### Prerequisites

- Go 1.21 or later
- Linux kernel 2.6+ (for epoll support)

### Installation

```bash
# Clone or download the library
git clone https://github.com/yourusername/net.git
cd net

# Initialize Go module
go mod tidy

# Build examples
go build -o bin/echo-server ./cmd/echo-server
go build -o bin/http-server ./cmd/http-server
go build -o bin/benchmark ./cmd/benchmark
```

### Run Echo Server

```bash
# Terminal 1: Start server
./bin/echo-server -port 8080

# Terminal 2: Test it
echo "Hello, World!" | nc localhost 8080
# Output: Hello, World!
```

### Run HTTP Server

```bash
# Start HTTP server
./bin/http-server -port 8081

# Visit in browser
open http://localhost:8081

# Or use curl
curl http://localhost:8081/hello
# Output: Hello, World!
```

### Benchmark Performance

```bash
# Terminal 1: Start echo server
./bin/echo-server -port 8080

# Terminal 2: Run benchmark
./bin/benchmark -port 8080 -connections 100 -duration 10

# Expected output:
# Requests/sec: 80,000+
# Throughput: 160+ MB/s
# Average Latency: <2ms
```

---

## 📖 Usage Examples

### Basic Echo Server

```go
package main

import (
    "io"
    net "github.com/yourusername/net"
)

func main() {
    // Create configuration
    cfg := net.DefaultConfig().
        WithPort(8080).
        WithMaxConns(10000)
    
    // Create listener
    listener, err := net.Listen(cfg)
    if err != nil {
        panic(err)
    }
    defer listener.Close()
    
    // Accept connections
    for {
        conn, err := listener.Accept()
        if err != nil {
            continue
        }
        
        // Handle in goroutine
        go func(c net.Conn) {
            defer c.Close()
            io.Copy(c, c) // Echo back
        }(conn)
    }
}
```

### HTTP/1.1 Server

```go
package main

import (
    "bufio"
    "fmt"
    "time"
    net "github.com/yourusername/net"
)

func main() {
    cfg := net.DefaultConfig().
        WithPort(8080).
        WithDeferAccept(1 * time.Second) // Optimize for HTTP
    
    listener, _ := net.Listen(cfg)
    
    handler := func(conn net.Conn) {
        defer conn.Close()
        reader := bufio.NewReader(conn)
        
        // Read request
        requestLine, _ := reader.ReadString('\n')
        
        // Send response
        response := "HTTP/1.1 200 OK\r\n"
        response += "Content-Type: text/plain\r\n"
        response += "Content-Length: 13\r\n"
        response += "\r\n"
        response += "Hello, World!"
        
        conn.Write([]byte(response))
    }
    
    server := net.NewServer(listener, handler, 0)
    server.Serve()
}
```

### With Graceful Shutdown

```go
package main

import (
    "os"
    "os/signal"
    "syscall"
    "time"
    net "github.com/yourusername/net"
)

func main() {
    cfg := net.DefaultConfig().WithPort(8080)
    listener, _ := net.Listen(cfg)
    
    // Setup signal handling
    sigChan := make(chan os.Signal, 1)
    signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
    
    // Start server
    server := net.NewServer(listener, handleConnection, 0)
    go server.Serve()
    
    // Wait for shutdown signal
    <-sigChan
    
    // Graceful shutdown with 30s timeout
    server.Shutdown(30 * time.Second)
}

func handleConnection(conn net.Conn) {
    defer conn.Close()
    // Your handler logic
}
```

---

## 🔧 Configuration Options

### Basic Configuration

```go
cfg := net.DefaultConfig()
cfg.Port = 8080                    // Listen port
cfg.MaxConns = 10000               // Max concurrent connections (0 = unlimited)
cfg.Backlog = 4096                 // SYN queue size
```

### Socket Options

```go
cfg.ReuseAddr = true               // SO_REUSEADDR - allow quick restart
cfg.ReusePort = false              // SO_REUSEPORT - multi-process load balancing
cfg.NoDelay = true                 // TCP_NODELAY - disable Nagle's algorithm
cfg.KeepAlive = true               // SO_KEEPALIVE - detect dead connections
cfg.QuickAck = true                // TCP_QUICKACK - disable delayed ACKs
```

### Advanced TCP Options

```go
cfg.DeferAccept = 1 * time.Second  // TCP_DEFER_ACCEPT - wait for data
cfg.FastOpen = true                // TCP_FASTOPEN - lower latency
cfg.SendBuffer = 256 * 1024        // SO_SNDBUF - send buffer size
cfg.RecvBuffer = 256 * 1024        // SO_RCVBUF - receive buffer size
```

### Builder Pattern

```go
cfg := net.DefaultConfig().
    WithPort(8080).
    WithMaxConns(10000).
    WithReusePort(true).
    WithLogger(logger)
```

---

## 📊 Performance

### Benchmarks

Tested on: Intel i7-9750H, 16GB RAM, Ubuntu 22.04

| Metric | Result | Workload |
|--------|--------|----------|
| Requests/sec | 85,000+ | 100 connections, 1KB messages |
| Throughput | 166 MB/s | Echo server, 1KB messages |
| Latency (p50) | 1.2ms | 100 concurrent connections |
| Latency (p99) | 3.5ms | 100 concurrent connections |
| Max connections | 10,000+ | Limited by file descriptors |

### Optimization Tips

**For Low Latency (RPC, Games):**
```go
cfg.NoDelay = true        // Disable Nagle
cfg.QuickAck = true       // Disable delayed ACKs
```

**For High Throughput (File Transfer):**
```go
cfg.NoDelay = false       // Enable Nagle
cfg.SendBuffer = 1024 * 1024
cfg.RecvBuffer = 1024 * 1024
```

**For HTTP Servers:**
```go
cfg.DeferAccept = 1 * time.Second  // Don't wake up until data arrives
cfg.NoDelay = true                  // Low latency for requests
```

---

## 🏗️ Architecture

### Component Overview

```
┌─────────────────────────────────────────┐
│         Application Layer                │
│    (HTTP, Redis, Custom Protocol)        │
└─────────────────────────────────────────┘
                    │
                    ▼
┌─────────────────────────────────────────┐
│          Server (server.go)              │
│  • Accept connections via epoll          │
│  • Connection limit enforcement          │
│  • Graceful shutdown coordination        │
└─────────────────────────────────────────┘
                    │
          ┌─────────┴─────────┐
          ▼                   ▼
┌──────────────────┐  ┌──────────────────┐
│ Listener         │  │ Connection       │
│ (listener.go)    │  │ (conn.go)        │
│ • Epoll loop     │  │ • Read/Write     │
│ • Accept queue   │  │ • Deadlines      │
│ • Stats tracking │  │ • Half-close     │
└──────────────────┘  └──────────────────┘
          │                   │
          └─────────┬─────────┘
                    ▼
┌─────────────────────────────────────────┐
│       Linux Kernel (syscalls)            │
│  socket • bind • listen • epoll_wait    │
│  accept • read • write • close          │
└─────────────────────────────────────────┘
```

---

## 📚 What Can You Build?

This library is a foundation for building:

### ✅ Ready to Build Now

- **HTTP/1.1 servers** - Web servers, REST APIs, proxies
- **WebSocket servers** - Chat, games, real-time dashboards
- **Redis clone** - Cache server, message queue, pub/sub
- **Custom databases** - KV stores, time-series, graph DBs
- **RPC frameworks** - JSON-RPC, custom protocols
- **Game servers** - Multiplayer, turn-based, MMO
- **Load balancers** - TCP/HTTP reverse proxies
- **Message queues** - NATS-like pub/sub, work queues

### ⚠️ Requires Additional Work

- **HTTP/2** - Needs TLS wrapper + binary framing
- **gRPC** - Requires HTTP/2 + Protobuf
- **TLS/HTTPS** - Wrap with `crypto/tls`

See [WHAT_TO_BUILD.md](WHAT_TO_BUILD.md) for detailed project ideas.

---

## 🧪 Testing

### Run All Tests

```bash
# Run test suite
go test -v

# With race detector
go test -v -race

# With coverage
go test -v -cover
```

### Test Coverage

- ✅ Graceful shutdown
- ✅ Concurrent connections (50+)
- ✅ Read/write timeouts
- ✅ Connection limits
- ✅ Large payloads (100KB+)

See [TESTING.md](TESTING.md) for the complete testing guide.

---

## 📖 Documentation

- **[LEARNING_GUIDE.md](LEARNING_GUIDE.md)** - Step-by-step exercises to rebuild from scratch
- **[TECHNICAL_DEEP_DIVE.md](TECHNICAL_DEEP_DIVE.md)** - In-depth implementation details
- **[WHAT_TO_BUILD.md](WHAT_TO_BUILD.md)** - Project ideas and protocols
- **[QUICK_REFERENCE.md](QUICK_REFERENCE.md)** - Common patterns and recipes
- **[TESTING.md](TESTING.md)** - Testing and benchmarking guide
- **[SETUP.md](SETUP.md)** - Installation troubleshooting

---

## 🎓 Learning Path

**New to network programming?** Follow this path:

1. **Week 1:** Read [LEARNING_GUIDE.md](LEARNING_GUIDE.md) - Build a simple server
2. **Week 2:** Complete the epoll exercises
3. **Week 3:** Build an HTTP/1.1 server
4. **Month 2:** Build a Redis clone
5. **Month 3:** Build a load balancer
6. **Beyond:** Build something you'll actually use!

**Remember:** Don't just copy the code. Rebuild it yourself to truly understand!

---

## 🐛 Known Limitations

- **Linux only** - Uses Linux-specific epoll API
- **No TLS** - Requires wrapping with `crypto/tls`
- **TCP only** - No UDP support
- **No HTTP parser** - You build the protocol layer

---

## 🤝 Contributing

Contributions are welcome! Areas for improvement:

- [ ] Add UDP support
- [ ] Port to macOS (kqueue) and Windows (IOCP)
- [ ] Built-in TLS support
- [ ] More example protocols (MQTT, STOMP, etc.)

---

## 📝 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

---

## 🙏 Acknowledgments

- **W. Richard Stevens** - For the networking bible
- **Dan Kegel** - For documenting the C10K problem
- **Linux kernel team** - For epoll
- **Go team** - For goroutines and channels

---

**Built with ❤️ for learning and understanding network programming**