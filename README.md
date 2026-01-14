# ZotDonate - Multi-Threaded Charity Donation Server

A high-performance, multi-threaded charity donation server implemented in C, demonstrating advanced concurrent programming patterns and synchronization techniques using POSIX threads.

## Overview

ZotDonate is a networked server application that processes charity donations from multiple concurrent clients. The project implements **three distinct threading architectures** to explore different approaches to concurrency, synchronization, and thread safety:

| Server | Architecture | Synchronization Model |
|--------|-------------|----------------------|
| `MTserver` | Multi-Threaded | Fine-grain mutex locking |
| `RWserver` | Readers-Writers | `pthread_rwlock_t` with reader preference |
| `PCserver` | Producer-Consumer | Semaphores with circular buffer |

## Features

- **Concurrent Client Handling**: Supports multiple simultaneous client connections
- **Thread-Safe Data Structures**: Protected shared state using mutexes, rwlocks, and semaphores
- **Graceful Shutdown**: Signal handling (SIGINT) with clean thread termination
- **Transaction Logging**: Thread-safe logging of all donation activities
- **Statistics Tracking**: Real-time tracking of donations, top donors, and charity totals

## Architecture

### Multi-Threaded Server (MTserver)
Each client connection spawns a dedicated handler thread. Uses **fine-grain locking** with per-charity mutexes to maximize concurrency when updating different charities simultaneously.

```
┌─────────────┐     ┌─────────────┐
│   Client    │────▶│   Thread    │────▶ charity_locks[i]
└─────────────┘     └─────────────┘
┌─────────────┐     ┌─────────────┐
│   Client    │────▶│   Thread    │────▶ charity_locks[j]
└─────────────┘     └─────────────┘
```

### Readers-Writers Server (RWserver)
Separates clients into **readers** (observers querying data) and **writers** (donors making contributions). Implements reader-preference policy allowing multiple concurrent reads while writes are exclusive.

```
┌──────────────┐                    ┌─────────────────┐
│ Reader Port  │───▶ Reader Threads │  pthread_rwlock │
└──────────────┘         (many)     │   (rdlock)      │
                                    └─────────────────┘
┌──────────────┐                    ┌─────────────────┐
│ Writer Port  │───▶ Writer Thread  │  pthread_rwlock │
└──────────────┘        (one)       │   (wrlock)      │
                                    └─────────────────┘
```

### Producer-Consumer Server (PCserver)
Decouples message reception from processing using a **bounded buffer**. Client threads (producers) enqueue jobs while a pool of job threads (consumers) process them.

```
┌─────────┐    ┌─────────────────────────────────┐    ┌─────────┐
│ Client  │───▶│  Circular Buffer (5 slots)      │───▶│ Job     │
│ Threads │    │  sem_empty ◄──────► sem_full    │    │ Threads │
│(produce)│    └─────────────────────────────────┘    │(consume)│
└─────────┘                                           └─────────┘
```

## Protocol

The server implements a binary protocol with the following message types:

| Command | Code | Description |
|---------|------|-------------|
| `DONATE` | 0x00 | Make a donation to a charity (0-4) |
| `CINFO` | 0x01 | Query charity information |
| `TOP` | 0x02 | Get top 3 highest donations |
| `LOGOUT` | 0x03 | Disconnect from server |
| `STATS` | 0x04 | Get highest/lowest charity stats (RW only) |
| `ERROR` | 0xFF | Error response |

## Building

```bash
# Build all servers
make

# Build individual servers
make MTserver
make RWserver
make PCserver

# Clean build artifacts
make clean
```

## Usage

### Multi-Threaded Server
```bash
./bin/ZotDonate_MTserver <PORT> <LOG_FILE>

# Example
./bin/ZotDonate_MTserver 3200 donations.log
```

### Readers-Writers Server
```bash
./bin/ZotDonate_RWserver <READER_PORT> <WRITER_PORT> <LOG_FILE>

# Example
./bin/ZotDonate_RWserver 3200 4000 donations.log
```

### Producer-Consumer Server
```bash
./bin/ZotDonate_PCserver <PORT> <NUM_JOB_THREADS> <LOG_FILE>

# Example
./bin/ZotDonate_PCserver 3200 4 donations.log
```

## Project Structure

```
zotdonate/
├── include/
│   ├── debug.h          # Debug/logging macros
│   ├── linkedlist.h     # Thread-safe linked list
│   ├── protocol.h       # Message protocol definitions
│   ├── server.h         # Common server utilities
│   ├── MThelpers.h      # Multi-threaded server helpers
│   ├── RWhelpers.h      # Readers-writers server helpers
│   └── PChelpers.h      # Producer-consumer server helpers
├── src/
│   ├── linkedlist.c     # Linked list implementation
│   ├── MTserver.c       # Multi-threaded server main
│   ├── MThelpers.c      # MT helper implementations
│   ├── RWserver.c       # Readers-writers server main
│   ├── RWhelpers.c      # RW helper implementations
│   ├── PCserver.c       # Producer-consumer server main
│   └── PChelpers.c      # PC helper implementations
├── bin/                 # Compiled binaries
├── Makefile
└── README.md
```

## Synchronization Strategies

### Fine-Grain vs Coarse-Grain Locking

| Approach | Pros | Cons | Used In |
|----------|------|------|---------|
| **Fine-grain** | High concurrency, minimal contention | Complex, potential deadlocks | `charity_locks[5]` |
| **Coarse-grain** | Simple, easy to reason about | Lower concurrency | `stats_lock`, rwlocks |

### Synchronization Primitives Used

- **`pthread_mutex_t`**: Mutual exclusion for critical sections
- **`pthread_rwlock_t`**: Reader-writer locks for read-heavy workloads  
- **`sem_t`**: Counting semaphores for producer-consumer coordination
- **`volatile sig_atomic_t`**: Signal-safe flags for graceful shutdown

## Technical Highlights

- **Race Condition Prevention**: Heap-allocated thread arguments to avoid stack reference issues
- **Non-blocking Thread Cleanup**: Uses `pthread_tryjoin_np()` for periodic cleanup of terminated threads
- **Graceful Shutdown Sequence**: Proper signal propagation and thread joining on SIGINT
- **Circular Buffer Implementation**: Lock-free indices with semaphore-based synchronization
- **Double-Check Locking**: Optimized read-check-then-write pattern for `maxDonations` updates

## Output Format

### Charity State (stdout)
```
<charity_id>, <num_donations>, <top_donation>, <total_amount>
```

### Server Statistics (stderr)
```
<client_count>
<top1>, <top2>, <top3>
```

### Log File Format
```
# MTserver / RWserver
<fd> DONATE <charity> <amount>
<fd> CINFO <charity>
<fd> TOP
<fd> LOGOUT

# PCserver
<job_id> <fd> DONATE <charity> <amount>
<job_id> <fd> CINFO <charity>
<job_id> <fd> TOP
<thread_id> <fd> LOGOUT
```

## Dependencies

- GCC with C11 support
- POSIX threads (`-lpthread`)
- Linux (uses `pthread_tryjoin_np`, a GNU extension)

## References

- Bryant & O'Hallaron, *Computer Systems: A Programmer's Perspective*
- [POSIX Threads Programming Guide](https://computing.llnl.gov/tutorials/pthreads/)

## License

MIT License
