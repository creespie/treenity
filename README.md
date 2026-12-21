*This project has been created as part of the 42 curriculum by lurossi and teammates.*

# treenity

## Description

treenity is a small message broker written in Go. Programs on the same machine
create **topics**, **produce** messages into them and **subscribe** to them, like
a miniature Kafka that runs entirely on local inter-process communication.

There is no network socket: the server and its clients talk through **named
pipes (FIFOs)**, one line of JSON per message.

- The server creates a FIFO at `/tmp/operator.server.<pid>` and prints its path.
- Each client creates its own reply FIFO, sends a JSON request to the server's
  FIFO and reads the answer from its own.
- Each subscriber gets a dedicated FIFO that the server writes deliveries into.

### Features

- **Topics** with ordered messages, each identified by an **offset**.
- **Subscribers** that can start from any offset and **commit** what they have
  read, so a subscriber that reconnects picks up where it left off.
- **Prefix routing**: a subscriber can ask only for messages whose key starts
  with a given prefix (binary keys supported).
- **Dead-client detection**: a subscriber that stops reading is noticed through
  `EPIPE` on its FIFO and removed.
- **Graceful shutdown** on `SIGINT`/`SIGTERM`: pending messages are delivered,
  every subscriber is told the server is closing, goroutines get up to 5
  seconds to finish, then every FIFO is removed.
- A **generic hash map** written from scratch (`internal/utils`) instead of
  Go's built-in `map`.

### How it is built

| Part | Path | Role |
| --- | --- | --- |
| Protocol | `internal/protocol.go` | request, response and delivery types, shared by server and client |
| Server | `internal/server` | reads requests, owns topics and clients, one goroutine per subscriber |
| Prefix index | `internal/server/prefixindex.go` | finds the subscribers interested in a message key |
| Client | `cmd/client` | command-line client for every operation |

Concurrency uses goroutines, channels, `sync.RWMutex` for topics and clients,
and a `sync.WaitGroup` for shutdown.

## Instructions

### Requirements

- Go (see `go.mod` for the version)
- Linux or macOS (named pipes)

### Build and test

```sh
make        # builds ./server and ./client
make test   # runs the unit tests (go test -v ./...)
make re     # rebuilds from scratch
```

### Usage

Start the server; it prints the path of its FIFO:

```sh
./server
# /tmp/operator.server.12345
```

Then, from other terminals, with that path as the first argument:

```sh
./client /tmp/operator.server.12345 create orders
./client /tmp/operator.server.12345 list
./client /tmp/operator.server.12345 produce orders            # type messages, one per line
./client /tmp/operator.server.12345 subscribe orders alice    # reads messages as they arrive
./client /tmp/operator.server.12345 subscribe orders bob --prefix eu. --offset 10
./client /tmp/operator.server.12345 info alice
```

Topic and subscriber names must match `^[a-zA-Z0-9_.-]{1,32}$`. With `--raw`,
messages are binary records (`[key size][key][value size][value]`, sizes as
little-endian `uint32`) instead of text lines.
