# Code guide

For readers who know some programming. If the ideas are new, start with
[Explained simply](explained-simply.md).

## Following one write through the code

1. `Client.Put` in [kv/client.go](../kv/client.go) gives the request a sequence
   number and sends it to the node it thinks is the leader. It keeps trying
   other nodes until one answers, always with the same number.
2. `Server.write` in [kv/server.go](../kv/server.go) hands it to Raft with
   `Propose` and waits for that log position to be applied.
3. `Raft.Propose` in [raft/replication.go](../raft/replication.go) appends it to
   the leader's log, saves the log, and wakes one goroutine per follower.
4. Those goroutines (`replicate`) send it on. The followers save it and reply.
5. `advanceCommit` sees that a majority has it and moves the commit index.
6. `applyLoop` in [raft/raft.go](../raft/raft.go) passes it to the store on
   every node. `store.apply` in [kv/store.go](../kv/store.go) skips it if it is
   a repeat.
7. The waiting `Server.write` gets the result and answers the client.

## Where each problem is solved

| Problem | Where | How |
| --- | --- | --- |
| Tied elections | `resetDeadline` | Random timeout, between 1x and 2x the minimum |
| Two leaders in one term | `HandleRequestVote` | One vote per term, saved before replying |
| New leader missing data | `HandleRequestVote` | Refuse candidates whose log is behind |
| Split brain | `advanceCommit` | Nothing commits without a majority |
| Leader cut off from the rest | `checkQuorum` | Steps down when it can't reach a majority |
| Stale reads | [raft/read.go](../raft/read.go) | Confirm leadership after the read arrives |
| Repeated requests | `store.apply` | Last sequence number and answer kept per client |
| Log growing forever | [raft/snapshot.go](../raft/snapshot.go) | Replace old entries with a snapshot |
| Crash while saving | [raft/storage.go](../raft/storage.go) | Write a new file, sync, then rename |

## Details that are easy to get wrong

- **A new leader writes an empty entry.** It can't safely count copies of
  entries from earlier terms (figure 8 in the Raft paper). Committing one entry
  of its own commits everything before it, and reads wait for that.
- **A follower doesn't cut its log just because a message is shorter.** The
  message may be old and delayed. It cuts only where terms really disagree.
- **A log position alone doesn't prove your write succeeded.** Another leader
  may have filled it. `Propose` returns the term too, and `Server` compares it.
- **Repeats are detected when applying, not on arrival.** Every node must reach
  the same decision, and the record of past requests must be in the snapshot.
- **The snapshot is saved before the shortened log.** In the other order, a
  crash in between would lose entries. Start-up handles the overlap.
- **"Gave up" doesn't mean "didn't happen".** If the client runs out of time, a
  write may still commit later. The error message says so.

## How it is tested

[internal/cluster](../internal/cluster) runs whole clusters in one process on a
pretend network. Tests use Go's `testing/synctest`, whose fake clock skips over
waiting, so minutes of cluster time take seconds.

- `TestChaos` records every operation under constant failures and checks the
  history with [internal/lincheck](../internal/lincheck).
- `TestSplitBrain` asks a cut-off leader to write and read before it notices.
- `TestRetryIsNotAppliedTwice` repeats a request across a leader change and a
  restart from a snapshot.
- [raft/raft_test.go](../raft/raft_test.go) checks single rules directly,
  including the figure 8 case.
- [rpcnet/rpcnet_test.go](../rpcnet/rpcnet_test.go) uses real TCP and files.

Passing tests are good evidence, not a proof.

A good way to learn is to break a rule and see which test notices. For example,
make `ReadIndex` skip its confirmation step, or remove the repeat check in
`store.apply`.

## Known limits

- **No security.** No authentication or encryption between nodes or clients.
- **Fixed membership.** Nodes can't be added or removed while running.
- **Slow writes.** Every change to the log rewrites and syncs the whole state
  file. A real system appends to a write-ahead log and groups writes together.
- **Snapshots go in one message.** A snapshot that takes over five seconds to
  send never arrives. Heartbeats to that follower also pause while it is sent.
- **Client records are never removed.** The store remembers every client ID it
  has seen, and each `kvctl` write command uses a new one.
- **No pre-vote.** A node that was cut off returns with a high term and can
  force one unnecessary election. That costs a short pause, never data.
- **File damage is not always detected.** There are no checksums. A node refuses
  to start if it can't read a file at all, but could miss subtler damage.

Each of these makes a good next project.

## Further reading

- [The Raft paper](https://raft.github.io/raft.pdf), by Ongaro and Ousterhout.
  Figure 2 is the summary that most of `raft/` follows.
- [raft.github.io](https://raft.github.io) has an interactive animation.
- [MIT 6.5840](https://pdos.csail.mit.edu/6.824/), the course whose labs build a
  similar system.
