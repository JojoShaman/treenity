_This project has been created as part of the 42 curriculum by srosu._

# Tree_nity

## Description

Tree_nity is a small message queue system written in Go. It introduces Inter Process Communication (IPC) and the main concepts around it: topics, producers and consumers, concurrency, and efficient data structures for asynchronous, event-driven communication.

A single **server** process stores messages in topics. Any number of **client** processes can create topics, produce messages, subscribe to a topic (optionally filtered by a key prefix) and inspect their own state. Server and clients communicate only through named pipes (more in the IPC Choice section).

Main features:

- Topics, each handled by its own goroutine.
- Producers sending `key:value` text messages or binary records (`--raw`).
- Consumers identified by a name, with a server-side offset that survives disconnections.
- Prefix filtering: a consumer only receives the messages whose key starts with its prefix.
- Liveness detection (heartbeat and broken-pipe detection) and graceful shutdown on `SIGINT` / `SIGTERM`.

## Instructions

### Requirements

- Go (version declared in `go.mod`)
- Linux or macOS (named pipes are created in `/tmp`)

### Build

```sh
make        # builds ./server and ./client
make clean  # removes the generated binaries
make re     # clean, then all
make test   # builds and runs all the unit tests
```

### Run

Start the server. It prints its IPC identifier, which every client needs:

```sh
./server
/tmp/treenity.server.1337
```

In other terminals:

```sh
./client /tmp/treenity.server.1337 create user_events
./client /tmp/treenity.server.1337 list
./client /tmp/treenity.server.1337 subscribe user_events client0 --prefix user.create &
echo "user.create:alice" | ./client /tmp/treenity.server.1337 produce user_events
./client /tmp/treenity.server.1337 info client0
```

### Commands

| Command | Description |
| --- | --- |
| `create <topic>` | Creates a topic. |
| `list` | Lists the existing topics. |
| `produce <topic> [--raw]` | Reads messages from stdin and sends them to the topic. Text mode expects `key:value` lines (cut at the first `:`). With `--raw`, each record is `[keysize:4][key][valuesize:4][value]` with little-endian sizes. |
| `subscribe <topic> <name> [--prefix <p>] [--offset <n>] [--raw]` | Prints the messages of the topic whose key starts with the prefix. With `--raw` the messages are written in binary form. |
| `info <name>` | Prints the metadata of a subscriber as JSON (`client`, `topic`, `offset`, `prefix`, `ipc`). |

Limits: a key and its value together are at most 1024 bytes. Topic and client names match `[a-zA-Z0-9_.-]{1,32}`.

### Exit codes (client)

| Code | Meaning |
| --- | --- |
| 0 | Success (also on a clean shutdown of the server). |
| 1 | General error. |
| 2 | Client error (unknown topic, client already connected, ...). |
| 3 | IPC error (server not responding, broken pipe). |

### Stopping

`Ctrl+C` (or `SIGTERM`) on the server performs a graceful shutdown. `Ctrl+C` on a subscriber sends a `Disconnect` request and exits.

## Resources

- `man 7 fifo`, `man 7 pipe`, `man 3 mkfifo`: https://man7.org/linux/man-pages/man7/fifo.7.html
- Go standard library, packages `os`, `syscall`, `sync`, `os/signal`: https://pkg.go.dev/
- Effective Go: https://go.dev/doc/effective_go
- Go Concurrency Patterns: Pipelines and cancellation: https://go.dev/blog/pipelines
- The Go memory model: https://go.dev/ref/mem
- Trie (prefix tree) and hash tables with separate chaining, any algorithms textbook.
- Apache Kafka documentation, for the ideas of topics, offsets and consumers: https://kafka.apache.org/documentation/
- Conventional Commits: https://www.conventionalcommits.org/

### Use of AI

An AI assistant (Claude) was used as a pair-programming and learning tool, not as a replacement for understanding:

- Explaining Go concepts (channel semantics, `select`, `sync.RWMutex`, `errors.As`, `signal.Notify`, the race detector) and FIFO behaviour (`O_NONBLOCK`, `EPIPE`, blocking opens).
- Helping to debug (nil channels, protocol desynchronisation, blocking `open` calls on FIFOs).
- Reviewing the code and listing the points to fix (concurrency, conformity with the subject, cleanup).
- Helping with the heartbeat design and the graceful shutdown sequence.
- Drafting the unit tests of the prefix filter and of the `info` output, which we then reviewed, ran with `-race` and adapted.
- Drafting this README, the Makefile and the Git workflow, which we checked against the subject.

Every part was read, tested and discussed between us before being kept.

## Architecture

The diagram below shows how a request travels from the client to the server and how the answers come back.

```mermaid
graph TD
    subgraph Client["Client"]
        Args["Command line"]
        Stdin["stdin"]
        Stdout["stdout"]
        Encode["Encode"]
        ProduceLoop["Produce loop"]
        ReplyFifo["Reply FIFO"]
        SubFifo["Subscriber FIFO"]
        Consume["Consume"]
        HBc["Heartbeat goroutine (every 1 s)"]
    end

    subgraph Protocol["Protocol"]
        Create["Create"]
        Check["Check"]
        Prod["Produce"]
        Sub["Subscribe"]
        Commit["Commit"]
        HB["Heartbeat"]
        Disconnect["Disconnect"]
        List["List"]
        Info["Info"]
    end

    subgraph Server["Server"]
        HT["HashTable (clients)"]
        Topic["Topic (one goroutine per topic)"]
        PF["Prefix Filter"]
        Deliver["Deliver (one goroutine per consumer)"]
        Watch["watchClients"]
    end

    Args -->|"arguments"| Encode
    Encode -->|"sends a request on the server FIFO"| Protocol
    Stdin -->|"key:value lines or raw records"| ProduceLoop
    ProduceLoop -->|"one request per message"| Prod

    ReplyFifo -->|"WaitReply prints the reply"| Stdout
    SubFifo -->|"reads messages"| Consume
    Consume -->|"prints each message"| Stdout
    Consume -->|"commits the offset after each message"| Commit
    Consume -->|"starts"| HBc
    HBc -->|"sends a heartbeat"| HB
    Consume -->|"on Ctrl+C"| Disconnect

    Create -->|"creates the topic and its goroutine"| Topic
    Check -->|"looks up the topic"| Topic
    Prod -->|"queues the message"| Topic

    Sub -->|"inserts or updates the client"| HT
    Sub -->|"registers the consumer"| Topic
    Topic -->|"inserts consumer name and prefix"| PF
    Topic -->|"starts"| Deliver

    Commit -->|"updates the client offset"| HT
    Commit -->|"wakes up if messages are pending"| Deliver

    HB -->|"updates LastSeen"| HT
    Watch -->|"reads LastSeen"| HT
    Watch -->|"drops clients silent for 3 s"| Topic

    Disconnect -->|"marks the client as disconnected"| HT
    Disconnect -->|"removes the consumer"| Topic
    Topic -->|"removes consumer from"| PF

    Deliver -->|"reads stored messages"| Topic
    Deliver -->|"matches the prefix"| PF
    Deliver -->|"writes on the client FIFO"| SubFifo
    Deliver -->|"broken pipe: drops the client"| Topic

    List -->|"reads the topic list"| Topic
    Info -->|"reads client metadata"| HT

    Topic -.->|"reply: topic list, OK or topic not found"| ReplyFifo
    HT -.->|"reply: info JSON"| ReplyFifo
```

### Code layout

- `protocol/`: request and response types, binary encoding and decoding, status codes, name validation, help text. It is shared by the client and the server so that both sides always agree on the wire format.
- `cmd/server/`: the server (request dispatch, topics, delivery, hashtable, prefix filter).
- `cmd/client/`: the client (argument encoding, produce loop, consumer loop, heartbeat).

### Goroutine model

| Goroutine | Role |
| --- | --- |
| Main (`listen`) | Receives decoded requests from a channel and dispatches them to the handlers. Also waits for `SIGINT` / `SIGTERM`. |
| `waitRequest` | Reads the server FIFO, decodes requests and pushes them to the main loop. |
| One per topic (`Topic.run`) | Sole owner of the topic's prefix filter. It appends produced messages to the storage, inserts and removes consumers, and wakes up the matching consumers. |
| One per consumer (`deliver`) | Writes the matching messages on the client's FIFO, in order, and tracks what it has already sent. |
| `watchClients` | Every second, drops the clients that have been silent for more than 3 seconds. |

The handlers never touch a topic's internals: they send a message on the topic's `requests` channel, so all changes to the prefix filter of a topic happen in a single goroutine.

### Synchronisation strategy

- `Server.mu` (`sync.RWMutex`) protects the topic map, the list of topics and the client hashtable, including the fields of each `ClientMeta` (offset, connection state, `LastSeen`). Readers (`list`, `info`, `check`, `watchClients`) use the read lock. Locks are always released before sending on a channel or touching a FIFO.
- `Topic.mu` (`sync.RWMutex`) protects the message storage: the topic goroutine appends under the write lock, the delivery goroutines read under the read lock.
- The prefix filter has no lock: only its topic goroutine uses it.
- Channels carry events instead of shared state: `requests` (handlers to topic), `notify` (wake up a consumer, buffered with a non-blocking send so a wake-up is never lost or blocking), `done` (stop a consumer), `quit` (global shutdown).
- The code is tested with `go test -race`, and the server was also run under the race detector with several clients.

### Delivery, offsets and liveness

- Each message has an offset (its index in the topic). A consumer commits `offset + 1` after printing a message. The server only moves a client's offset forward, so a late or duplicated commit cannot go back in time.
- A client name is persistent: if it reconnects, it resumes from its committed offset unless `--offset` is given, or the topic changes (then it starts at 0).
- A client that is already connected cannot subscribe again under the same name.
- A dead client is detected in two ways: a write on its FIFO fails with `EPIPE`, or its heartbeat (sent every second by the subscriber) stops for more than 3 seconds. Its consumer is then removed and its FIFO deleted, but its metadata and offset are kept.
- On `SIGINT` / `SIGTERM`, the server stops accepting new work, lets every consumer flush its pending messages, waits up to 5 seconds for their commits, sends a shutdown marker (status `4`, empty payload) so the subscribers exit with code 0, and removes the FIFOs. If the server crashes instead (`kill -9`), subscribers see the end of their FIFO and exit with code 3.

## IPC Choice

We chose **named pipes (FIFOs)**.

Reasons:

- They are part of the allowed mechanisms and need nothing but the standard library (`syscall.Mkfifo`, `os.OpenFile`).
- They behave like files: easy to inspect in `/tmp`, easy to clean, and they integrate naturally with Go's `os.File` and goroutines.
- Their blocking semantics (a read blocks until data is available) map well to one goroutine per reader.

Bidirectional communication is achieved with several unidirectional FIFOs:

| FIFO | Created by | Direction | Use |
| --- | --- | --- | --- |
| `/tmp/treenity.server.<pid>` | server | clients to server | All requests. The server opens it in `O_RDWR`, so reads never see an end of file when the last client closes it. |
| `/tmp/treenity.reply.<pid>` | each client | server to client | The answer to one command. Opened by the client in `O_RDWR` before sending its request; the server opens it with `O_WRONLY \| O_NONBLOCK`. |
| `<ipc>.<name>` | subscriber | server to client | The message stream. The client creates it and opens it for reading in a goroutine before sending `subscribe`; the server opens it with `O_NONBLOCK` so that a dead reader gives `EPIPE` immediately instead of blocking. |

The pid of the client identifies its reply FIFO, so the server can answer any client without keeping a connection open.

Wire format (little-endian):

- Request: `[type:1][pid:4][bodyLen:4][body]`
- Response: `[status:1][len:4][payload]`
- Message sent to a subscriber (payload): `[offset:4][keysize:4][key][valuesize:4][value]`

Status codes: `0` OK, `1` general error, `2` client error, `3` IPC error, `4` shutdown marker. Only the `info` answer is JSON; the other answers are plain text.

## Data Structures

### Client metadata: hashtable

The server stores one `ClientMeta` per client name (topic, offset, prefix, FIFO path, connection state, last heartbeat, consumer) in a hashtable we implemented ourselves:

- Separate chaining: each bucket is a linked list of entries.
- djb2 hash function on the client name.
- 64 buckets at the start. When the load factor goes above 0.75, the table doubles and all the entries are re-inserted.
- Operations: `Insert`, `Get`, `Delete` and `Each` (iteration, used by the heartbeat watcher and the shutdown cleanup).

Why: lookups by name happen on every `subscribe`, `commit`, `heartbeat`, `disconnect` and `info`, so an average O(1) access matters more than ordered iteration. Chaining is simple, never fails when the table is dense, and resizing keeps the chains short.

### Prefix matching: trie

Each topic has a prefix filter implemented as a trie indexed by bytes:

- A node has a map of children (`map[byte]*Node`) and the list of consumers whose prefix ends at this node.
- `Insert(prefix, consumer)` walks or creates one node per byte of the prefix.
- `Match(key)` walks the key from the root and collects the consumers found on every node of the path. A consumer with prefix `user.` therefore matches `user.create`, and a consumer with the empty prefix (stored on the root) matches everything.
- `Remove(prefix, consumer)` walks to the node and removes the consumer from it.

Why: the cost of `Match` depends only on the length of the key (at most 1024 bytes), not on the number of subscribers. The naive alternative, testing every consumer with `strings.HasPrefix`, costs one comparison per consumer for each produced message. With many consumers sharing prefixes, the trie also stores each common prefix only once.

## Testing

Unit tests use Go's standard `testing` package. They live next to the code, in `cmd/server`:

- `prefix_filter_test.go` covers the prefix matching: table-driven basic matches, an empty filter, the empty prefix receiving everything, several consumers on the same prefix, mixed prefixes (nested and disjoint), `Remove` (existing, empty prefix and absent consumer) and a large-scale test with many consumers and keys.
- `info_test.go` checks that the `info` answer is the expected JSON, with the fields in the expected order (also with an empty prefix).

Run them with:

```sh
make test
```

which runs `go test -race ./...`. To run only the prefix tests, verbosely:

```sh
go test -race -v -run 'Match|Remove|Prefix' ./cmd/server
```

The target returns a non-zero exit code when a test fails. The `-race` flag enables Go's data race detector, which is important here since the filter, the storage and the client table are shared between goroutines.