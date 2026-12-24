# Mini Redis — Built with Rust and Tokio

A Redis-inspired in-memory key-value server built from scratch using **Rust** and **Tokio**.

This project explores how an asynchronous TCP server works internally, including network communication, protocol parsing, command handling, shared state, concurrency, and background tasks.

The goal is to understand the systems programming concepts behind a Redis-like server rather than simply use an existing Redis implementation.

## Features

- **Asynchronous TCP server** — Handle client connections using Tokio.
- **RESP protocol** — Parse and encode Redis Serialization Protocol (RESP) frames.
- **Connection management** — Read and write data over TCP connections.
- **Command handling** — Parse incoming commands and dispatch them to the appropriate handlers.
- **In-memory storage** — Store key-value pairs using shared application state.
- **Key expiration (TTL)** — Automatically expire keys using Tokio timers and background tasks.
- **Publish/Subscribe** — Use Tokio broadcast channels for message distribution.
- **Concurrent clients** — Handle multiple client connections asynchronously.
- **Graceful shutdown** — Coordinate background task termination.

## Tech Stack

| Technology | Purpose |
|---|---|
| Rust | Systems programming language |
| Tokio | Asynchronous runtime |
| TCP | Client-server communication |
| RESP | Redis-compatible serialization protocol |
| Bytes | Efficient byte-buffer management |
| Tokio Sync | Shared state and message broadcasting |

## Architecture

The project follows a modular architecture where each module has a specific responsibility.

```text
                Redis Client
                     |
                     | TCP
                     |
              +-------------+
              |   Server    |
              +-------------+
                     |
              +-------------+
              | Connection  |
              +-------------+
                     |
              +-------------+
              | RESP Parser |
              |  & Frames   |
              +-------------+
                     |
              +-------------+
              |  Commands   |
              +-------------+
                     |
              +-------------+
              |  Database   |
              +-------------+
                /         \
               /           \
       Key-Value Store    Pub/Sub
               |
        Expiration Worker
```

### Project Structure

```text
src/
├── main.rs
├── lib.rs
├── buffer.rs
├── client.rs
├── connection.rs
├── db.rs
├── frame.rs
├── parse.rs
├── server.rs
├── shutdown.rs
└── cmd/
    ├── mod.rs
    └── ...
```

**Module responsibilities**

- `main.rs` — Application entry point.
- `lib.rs` — Library exports, shared types, and constants.
- `buffer.rs` — Buffer-related functionality.
- `client.rs` — Client-side communication.
- `connection.rs` — TCP connection abstraction and frame communication.
- `db.rs` — In-memory database, expiration management, and Pub/Sub state.
- `frame.rs` — RESP frame representation and serialization.
- `parse.rs` — Parsing incoming protocol data.
- `server.rs` — TCP server and client connection handling.
- `shutdown.rs` — Shutdown coordination.
- `cmd/` — Command definitions, parsing, and execution.

## Getting Started

### Prerequisites

- Rust and Cargo
- Basic understanding of TCP networking and asynchronous programming

Check your Rust installation:

```bash
rustc --version
cargo --version
```

### Clone the Repository

```bash
git clone https://github.com/abhishek10600/Mini-Redis-Tokio-Rust.git
cd tokio_mini_redis_project
```

### Build the Project

```bash
cargo build
```

### Run the Server

```bash
cargo run --bin server
```

### Run the CLI
```bash
cargo run --bin cli -- get name
```

### Run Tests

Run all tests:

```bash
cargo test
```

Run client tests:

```bash
cargo test --test client
```

Run server tests:

```bash
cargo test --test server
```

Run a specific test:

```bash
cargo test --test server key_value_timeout
```

## Concepts Explored

This project is also a practical exercise in understanding several important systems programming concepts:

- Asynchronous programming with `async` and `await`.
- Task spawning and concurrency with `tokio::spawn`.
- TCP networking and connection lifecycle management.
- Ownership and shared state using `Arc` and `Mutex`.
- Message broadcasting using Tokio channels.
- Protocol design and byte-level parsing.
- Background workers and timer-based execution.
- Synchronization using `Notify`.
- Testing asynchronous applications.

## Learning Objectives

The main objective is to understand how an asynchronous server works internally:

1. How a TCP server accepts and manages client connections.
2. How data travels between clients and servers.
3. How a protocol such as RESP represents commands and responses.
4. How concurrent tasks share application state safely.
5. How background workers perform operations such as key expiration.
6. How asynchronous systems coordinate tasks and handle shutdown.

## Disclaimer

This is an educational project inspired by Redis and the Tokio Mini-Redis learning material. It is not intended to be a production replacement for Redis.

## License

This project is licensed under the MIT License.
See the [LICENSE](LICENSE) file for details.
