# raftkv

A small database that keeps working, and keeps telling the truth, when some of
its computers crash or lose contact with each other.

It is written in Go with no outside libraries. The computers coordinate using
an algorithm called **Raft**, built here from scratch.

## The idea in one minute

Suppose you keep important notes in one notebook. If you lose it, everything is
gone. So you give copies to five friends. Now you have new problems:

- Two people tell different friends different things. Whose version is right?
- One friend was asleep and missed some updates. How do they catch up?
- The phone lines fail and the friends split into two groups that can't talk.
  How do you stop each group from writing its own version of history?

This project solves those problems, with computers instead of friends:

1. The computers **vote for a leader**. All changes go through it.
2. A change counts only once **more than half** of them have written it down.
3. If the leader disappears, the rest **vote for a new one**, and nothing that
   was confirmed is lost.

"More than half" is the key. Two groups can't both be more than half of the
same five computers, so there can never be two official versions.

What it stores is simple: names and values, like `balance = 100`. That is
called a *key-value store*. Real systems use the same idea for their most
critical data. For example, etcd, which also uses Raft, holds the state of
Kubernetes clusters.

**New to this? Read [Explained simply](docs/explained-simply.md) next.** It
needs no programming knowledge.

## See it happen

You need [Go](https://go.dev/dl/) 1.27 or newer.

```bash
go run ./cmd/demo
```

This starts five nodes ("node" just means one computer in the group), then
crashes the leader, cuts the network in two, and sends a payment twice. It
explains each step as it goes. Add `-v` to see the nodes' own messages.

## Run a real cluster

Build the programs:

```bash
go build -o bin/ ./cmd/...
```

Start three nodes, each in its own terminal:

```bash
./bin/kvserver -id 1
```

```bash
./bin/kvserver -id 2
```

```bash
./bin/kvserver -id 3
```

In a fourth terminal, save and read something:

```bash
./bin/kvctl put name Ada
```

```bash
./bin/kvctl get name
```

```bash
./bin/kvctl status
```

`status` shows which node is the leader. Press Ctrl-C in that node's terminal
and run `get name` again: the answer is still `Ada`. Stop a second node and
requests fail, because one node out of three is not more than half. Start the
nodes again and they catch up.

Other commands are `append`, `delete`, and `cas` (change a value only if it is
still what you expect). Each node keeps its files under `data/`.

## Run the tests

```bash
go test -race ./...
```

The most important one, `TestChaos`, has several clients read and write while
nodes crash, the network splits, and messages get lost, delayed and repeated.
It then checks that the recorded answers could have come from a single computer
that never failed. That property is called *linearizability*.

## What's inside

| Folder | What it does |
| --- | --- |
| `raft/` | Gets the nodes to agree: elections, copying the log, snapshots, safe reads |
| `kv/` | The key-value store on top, and the client that talks to it |
| `rpcnet/` | Sends messages between real machines |
| `cmd/` | The programs you run: `kvserver`, `kvctl`, `demo` |
| `internal/` | The pretend network and the history checker used by the tests |

- [Explained simply](docs/explained-simply.md): how it works, in everyday words
- [Code guide](docs/code-guide.md): where each idea lives in the code, and why
  it is written that way

## What this is not

This is for learning, not for data you can't afford to lose.

- There are no passwords or encryption. By default it listens only on your own
  machine; don't expose it to a network you don't trust.
- The list of nodes is fixed when you start. You can't add or remove one while
  it runs.
- It chooses clarity over speed. Each write rewrites a file on disk.

The [code guide](docs/code-guide.md#known-limits) has the full list.
