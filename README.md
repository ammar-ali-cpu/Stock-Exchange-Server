# Bourse Exchange Server

A concurrent, multi-client stock exchange server implemented in C using POSIX threads, TCP sockets, and a custom binary protocol. The server supports real-time order matching, live ticker broadcasts, account management, and graceful shutdown — all under concurrent load from multiple simultaneous traders.

---

## Features

- **Multi-client TCP server** — accepts concurrent trader connections, spawning a dedicated POSIX thread per client
- **Real-time order matching** — a dedicated matchmaker thread continuously matches buy/sell orders using price-time priority, broadcasting trade notifications to all connected clients
- **Custom binary protocol** — a fixed-size packet header + optional payload design over TCP, with full network byte order handling
- **Thread-safe data structures** — mutexes (including recursive mutexes for re-entrant locking), semaphores, and reference counting throughout
- **Account management** — per-trader balance and inventory tracking with atomic operations
- **Graceful shutdown** — SIGHUP signal handler triggers clean teardown: all connections are shut down, service threads are joined, and all resources are freed

---

## Architecture

```
main.c
├── Initializes client registry, accounts, traders, and exchange
├── Binds TCP socket and accepts connections in a loop
└── Spawns one thread per client → brs_client_service()

server.c  (brs_client_service)
└── Per-client service loop: receives packets, dispatches to handlers

exchange.c
├── Maintains sorted buy/sell order books (doubly linked lists)
├── Matchmaker thread (semaphore-driven) matches orders and broadcasts trades
└── Handles order posting, cancellation, and status queries

trader.c
├── Manages logged-in traders with reference counting
├── Sends/broadcasts packets with per-trader mutex locking
└── Recursive mutex on each trader to allow re-entrant sends

client_registry.c
├── Tracks all active client file descriptors
└── Semaphore-based wait for all clients to disconnect on shutdown

account.c
├── Lazy account creation on first login
└── Per-account mutex for safe balance/inventory updates

protocol.c
└── Reliable send/recv over TCP with EINTR handling and partial I/O loops
```

---

## Protocol

All communication uses a fixed-size `BRS_PACKET_HEADER` followed by an optional payload. All multi-byte fields are in **network byte order**.

### Client → Server
| Packet | Description |
|--------|-------------|
| `LOGIN` | Authenticate with a username |
| `STATUS` | Request current balance, inventory, bid/ask/last |
| `DEPOSIT` | Add funds to account |
| `WITHDRAW` | Remove funds from account |
| `ESCROW` | Add inventory |
| `RELEASE` | Remove inventory |
| `BUY` | Post a buy order (quantity + max price) |
| `SELL` | Post a sell order (quantity + min price) |
| `CANCEL` | Cancel a pending order by ID |

### Server → Client
| Packet | Description |
|--------|-------------|
| `ACK` | Request succeeded (optional status payload) |
| `NACK` | Request failed |
| `BOUGHT` | Your buy order was (partially) filled |
| `SOLD` | Your sell order was (partially) filled |
| `POSTED` | A new order was posted (broadcast) |
| `CANCELED` | An order was canceled (broadcast) |
| `TRADED` | A trade occurred (broadcast to all) |

---

## Order Matching

The exchange maintains two **sorted doubly linked lists**:
- **Buy orders** — sorted descending by price (highest bid first)
- **Sell orders** — sorted ascending by price (lowest ask first)

A dedicated **matchmaker thread** sleeps on a semaphore and wakes whenever a new order is posted. It matches the highest bid against the lowest ask when `bid >= ask`, computing trade price based on the last traded price relative to the spread. Partial fills are supported — orders remain in the book until fully consumed.

On a successful match:
1. Buyer receives a `BOUGHT` packet
2. Seller receives a `SOLD` packet
3. All connected traders receive a `TRADED` broadcast

---

## Build & Run

### Requirements
- Linux (POSIX-compliant)
- GCC
- Make

### Build
```bash
make
```

### Run
```bash
./bourse -p <port>
```

Example:
```bash
./bourse -p 8080
```

### Shutdown
Send SIGHUP to trigger a clean shutdown:
```bash
kill -HUP <pid>
```

---

## File Structure

```
bourse/
├── src/
│   ├── main.c              # Entry point, server socket setup, connection loop
│   ├── server.c            # Per-client service thread and packet dispatch
│   ├── exchange.c          # Order book, matchmaker thread, order matching logic
│   ├── trader.c            # Trader login/logout, reference counting, packet send
│   ├── client_registry.c   # Active connection tracking, shutdown coordination
│   ├── account.c           # Per-trader balance and inventory management
│   └── protocol.c          # Binary packet send/receive over TCP
├── include/
│   ├── protocol.h          # Packet types, header structs, payload structs
│   ├── exchange.h          # Exchange API
│   ├── trader.h            # Trader API
│   ├── client_registry.h   # Registry API
│   ├── account.h           # Account API
│   ├── server.h            # Client service thread declaration
│   └── debug.h             # Debug logging macros
├── tests/
│   └── bourse_tests.c      # Test suite
└── Makefile
```

---

## Concurrency Design

| Concern | Mechanism |
|---------|-----------|
| Per-client isolation | One POSIX thread per connection |
| Order book safety | Exchange-level mutex on all order list operations |
| Matchmaker wakeup | Semaphore posted on every new order |
| Trader reference counting | Recursive mutex + refcount to prevent use-after-free |
| Client registry safety | Mutex + semaphore for empty-wait on shutdown |
| Per-account balance/inventory | Per-account mutex for atomic updates |
| Graceful shutdown | SIGHUP → `creg_shutdown_all()` → `creg_wait_for_empty()` → module cleanup |
