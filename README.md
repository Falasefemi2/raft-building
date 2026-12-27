# raft-rebuild

A small implementation of the [Raft consensus algorithm](https://raft.github.io/raft.pdf) in Go, using only the standard library. Three nodes agree on an ordered log of `SET key value` commands and apply it to an in-memory key/value map.

It is a learning project. It handles the core algorithm carefully, but it is **not ready for production** (see [Limitations](#limitations)).

## What it does

- Leader election with randomized timeouts
- Log replication, with fast backtracking when a follower's log differs
- Commitment using the current-term rule, plus a no-op entry after each election
- Term, vote and log persisted to disk before the node acts on them
- TCP transport using `net/rpc`
- A command-line client

## Quick start

Requires Go 1.24 or newer.

```sh
go build -o raft .        # Windows: go build -o raft.exe .
```

Start each node in its own terminal (on Windows, use `.\raft.exe`):

```sh
./raft -id=1
./raft -id=2
./raft -id=3
```

Then, from a fourth terminal:

```sh
# Which node is the leader?
./raft -client -target localhost:8001 -status

# Send the write to the leader (here, node 2)
./raft -client -target localhost:8002 -command "SET name Femi"
```

The client prints `accepted`. That means the leader saved the entry, **not** that it is committed. Run `-status` again and check that the commit index has reached the entry's index.

## Flags

| Flag       | Mode   | Meaning                                            | Default                         |
| ---------- | ------ | -------------------------------------------------- | ------------------------------- |
| `-id`      | node   | This node's ID                                     | required                        |
| `-peers`   | node   | All members, as `id=host:port,...`                 | ports 8001 to 8003 on localhost |
| `-addr`    | node   | Listen address                                     | this ID's entry in `-peers`     |
| `-data`    | node   | State directory                                    | `data`                          |
| `-client`  | client | Run as a client                                    | off                             |
| `-target`  | client | Node to talk to                                    | required                        |
| `-status`  | client | Print role, term, indexes and log                  |                                 |
| `-command` | client | Submit `SET key value` (no spaces in key or value) |                                 |

Every node must be given the same `-peers` list.

## Layout

| File                            | Responsibility                                        |
| ------------------------------- | ----------------------------------------------------- |
| `node.go`                       | Node state                                            |
| `vote.go`                       | Handling vote requests                                |
| `election.go`                   | Timers, elections, role changes                       |
| `heartbeat.go`                  | AppendEntries: follower checks and leader replication |
| `commit.go`                     | Advancing the commit index                            |
| `apply.go`                      | Applying committed commands                           |
| `client.go`                     | Submitting commands and waiting for commitment        |
| `storage.go`, `file_storage.go` | Durable state                                         |
| `rpc.go`, `transport.go`        | Server and client sides of the network                |
| `cluster.go`, `main.go`         | Startup and command line                              |

## Design decisions

- **One mutex per node**, never held during a network call.
- **A failed save halts the node.** After a failed write, what is on disk is unknown, so it stops answering until restarted.
- **The log starts with a sentinel** at index 0, so real entries start at 1.
- **Commit state is not saved.** A restarted node replays its log once a leader tells it what is committed.

## Testing

```sh
go vet ./...
go test -race -count=1 ./...
go test -short ./...      # skips tests that wait for real election timeouts
```

The race detector needs cgo and a C compiler, which on Windows usually means installing one.

## Limitations

- No snapshots or log compaction: the log grows forever.
- No membership changes.
- Every save rewrites the whole log, and `fsync` runs under the node lock.
- Replication batches are unbounded, so a follower that is far behind may never fit one inside the 300 ms timeout.
- No authentication or TLS. Run it on a trusted network only.
- No client deduplication. After a timeout, the outcome of a write is unknown.
- No read API, so there are no linearizable reads.
- No PreVote, so a node rejoining after a partition can force an unnecessary election.
- A leader cut off from the majority keeps believing it is leader until it hears a higher term.
- On Windows, the directory is not synced after a save, so power-loss durability is weaker.
- No dedicated tests yet for replacing a conflicting entry across a full cluster restart, or for concurrent submissions.
