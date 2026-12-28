# Explained simply

This page explains the whole project without assuming you can program. The
technical name for each idea is in **bold**, so you can look it up later.

## The village record book

Picture a village with five clerks. Together they keep the official record of
who owns what. Each clerk has their own copy of the record book.

Clerks get sick. Letters between them get lost. Even so, the village needs:

- **One truth.** Whoever you ask, you get the same, current answer.
- **No lost records.** Once you're told "it's recorded", it stays recorded.
- **No long closures.** If a clerk or two is away, work carries on.

In this project the clerks are computers, called **nodes**, and the group is a
**cluster**. The record book is the **log**: a numbered list of changes, only
ever added to at the end.

Why a list of changes, rather than just the current facts? Because if every
clerk starts with an empty book and follows the same instructions in the same
order, they all end up with the same result. So the whole problem becomes one
question: *how do we all agree on the same list?* Answering it is called
**consensus**, and **Raft** is one well-known method.

## Choosing a head clerk

If all five took instructions at once, their lists would soon disagree. So one
is in charge: the **leader**. The others are **followers**.

The leader sends a short "I'm still here" note about 13 times a second, called
a **heartbeat**. If a follower hears nothing for a while, it assumes the leader
is gone and asks the others to vote for it. That is an **election**.

- Each clerk has **one vote per election**.
- To win you need **more than half** of all the clerks: 3 out of 5.
- Clerks refuse to vote for anyone whose book is **less complete than their
  own**. This is how confirmed records survive a change of leader.

What if everyone stands for election at once and the vote splits? Each clerk
waits a *random* time before standing, so one usually goes first and wins
before the others start. These are **randomized timeouts**.

Elections are numbered 1, 2, 3 and so on. The number is called the **term**,
and it goes on every letter. If you receive a letter with an old number, you
know the sender is out of date.

## Recording a change

You ask to set `balance = 100`.

```mermaid
sequenceDiagram
    participant You
    participant L as Leader
    participant F as Four followers
    You->>L: set balance = 100
    L->>L: writes it in its own book
    L->>F: please write down entry 7: balance = 100
    F-->>L: two reply "written"
    Note over L: 3 of 5 have it: now it is official
    L-->>You: ok
```

You hear "ok" only after more than half have it in writing. This is called
being **committed**. Any future leader also needs votes from more than half, so
at least one of those voters has your record and will refuse a candidate who
doesn't.

With each new entry the leader also says what the *previous* entry should be.
If a follower's book doesn't match, it says so. The leader then steps back to
the last point where they agree and corrects everything after it. That is how a
clerk who was away catches up. The message is called **AppendEntries**, and the
whole process is **log replication**.

## Three things that go wrong

### 1. The village is cut in two

A flood separates clerks A and B from C, D and E. A was the leader, and doesn't
know that anything has changed.

```mermaid
flowchart LR
    subgraph small["2 clerks: cannot confirm anything"]
        A["A: old leader"]
        B
    end
    subgraph big["3 clerks: carry on normally"]
        C["C: new leader"]
        D
        E
    end
    small x--x|flood| big
```

This is **split brain**, and it ruins systems that aren't ready for it: both
sides accept changes, and afterwards there are two histories.

Here, A can still write in its own book, but it can't get 3 of 5 to agree. So
it never says "ok". C, D and E are more than half, so they elect a leader and
carry on. When the flood ends, A sees a higher election number, steps down, and
replaces its unconfirmed entries with the official ones.

The price is that the smaller side can't serve anyone during the flood. That is
on purpose: this system would rather give **no answer than a wrong one**.

### 2. An old leader gives an old answer

Now the flood has just happened, and you ask A for the balance. A thinks it is
still in charge. If it simply read from its own book, it could tell you 100
when the other side has already changed it to 150.

So before answering any question, the leader asks the others, "am I still your
leader?" It answers only if more than half say yes. A can't get that, so it
won't answer. This check is called **ReadIndex**. An answer that is always
up to date in this way is called a **linearizable read**.

### 3. The same request arrives twice

You send "pay Bob $10". The payment is recorded, but the reply gets lost. You
hear nothing, so you send it again. Did you just pay $20?

No. Every request carries your ID and a running number, like a numbered cheque.
The clerks remember the last number they handled for you, and what they
answered. If number 12 arrives a second time, they repeat the old answer and
don't pay again. Doing something twice with the same effect as once is called
**idempotency**, and the numbers are **client sequence numbers**.

## The book gets too thick

After years of records the book is enormous, and a new clerk would have to read
it from page one. So now and then each clerk writes a summary: "as of entry
5000, here is who owns what". Then the first 5000 entries can be thrown away.

That summary is a **snapshot**. If a clerk has been away so long that the pages
they need are gone, the leader sends them the summary instead.

## What happens after a power cut

Before making any promise, a node writes it to disk: which election it is in,
who it voted for, and its log. Otherwise a node could restart, forget it had
already voted, and vote again. Then two leaders could win the same election.

## How many failures can it survive?

It works as long as more than half of the nodes are running and can reach each
other.

| Nodes | More than half | Can lose |
| --- | --- | --- |
| 3 | 2 | 1 |
| 4 | 3 | 1 |
| 5 | 3 | 2 |
| 7 | 4 | 3 |

Four nodes survive no more failures than three, which is why clusters usually
have an odd number.

It handles nodes that crash or go silent. It does *not* handle nodes that lie,
for example after being hacked. That is a harder problem, called **Byzantine
fault tolerance**.

## Quick glossary

| Term | In everyday words |
| --- | --- |
| Node | One computer in the group |
| Cluster | The whole group |
| Leader / follower | The one in charge / the ones copying it |
| Candidate | A node asking for votes |
| Term | Election number; higher means more recent |
| Heartbeat | "I'm still here" |
| Majority, or quorum | More than half of all nodes, including ones that are down |
| Log | The numbered list of changes |
| Committed | Stored by a majority, so permanent |
| State machine | The current facts you get by following the log from the start |
| Snapshot | A summary that replaces old log entries |
| Partition | A network failure that splits the nodes into groups |
| Linearizable | Behaves as if there were just one computer, always up to date |
| Idempotent | Doing it twice has the same effect as doing it once |

Next: watch all of this happen with `go run ./cmd/demo`, or see how it is built
in the [code guide](code-guide.md).
