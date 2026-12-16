# Multithreaded TCP File Server

A Linux-based file server written in C to explore event-driven networking, concurrent request processing, memory management, and synchronization using epoll and POSIX threads.

## Server (`server.c`)

The server uses non-blocking TCP sockets and epoll to manage multiple client connections. The main thread accepts connections and incrementally parses request headers. Once a request is ready, it is delegated to one of four worker threads through a synchronized FIFO work queue.

Each connection maintains its own state, buffer, file descriptor, and transfer progress. EPOLLONESHOT is used to coordinate connection ownership between the event loop and workers, allowing incomplete operations to resume when the socket becomes ready again.

### Supported operations

- `POST` — Upload a file using a temporary file that is renamed upon successful completion.
- `GET` — Retrieve a stored file.
- `LIST` — Return a snapshot of the registered files.
- `DELETE` — Remove a stored file.

Mutexes protect the shared work queue, client registry, and file registry. A condition variable allows idle workers to sleep until work becomes available. The server also handles partial socket operations, connection cleanup, and graceful shutdown.

## Vector (`vector.c`)

A generic, dynamically resizing container that stores `void *` pointers using a circular buffer. It is used to maintain the work queue, active client registry, and file registry.

- Amortized O(1) insertion and removal at either end.
- O(1) indexed access through logical-to-physical index mapping.
- Power-of-two capacity growth and allocation failure handling.
- Arbitrary insertion and removal with element shifting.
- Configurable cleanup and pointer ownership behavior.

The vector does not implement internal locking. Synchronization is managed externally by the server when accessing shared vectors.

## Build and run

Requires Linux or WSL, GCC, and POSIX threads.

```bash
gcc -std=c11 -Wall -Wextra -Wpedantic -O2 -pthread server.c -o server
./server
```

The server listens on `127.0.0.1:9001` and stores files in `server_files/`. The vector is included directly by `server.c`, so it does not need to be compiled separately.

## Project status

The server, client, and vector implementations are currently available. Further documentation and improvement will come in the near future.

## Development background

This project began as an independent exploration of systems programming.

This README was generated using Codex to improve reading comprehension and breadth of coverage.
