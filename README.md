# pBFT Consensus — Go Implementation

A Proof of Concept (POC) implementation of **Practical Byzantine Fault Tolerance (pBFT)** in Go, based on the original Castro & Liskov paper (MIT, 1999) .

---

## Table of Contents

- [Byzantine Fault Tolerance](#byzantine-fault-tolerance)
- [The pBFT Algorithm](#the-pbft-algorithm)
  - [Safety Guarantee: n ≥ 3f + 1](#safety-guarantee-n--3f--1)
  - [Phase 1 — Pre-Prepare](#phase-1--pre-prepare)
  - [Phase 2 — Prepare](#phase-2--prepare)
  - [Phase 3 — Commit](#phase-3--commit)
  - [View Change](#view-change)
  - [Message Authentication and Digest Integrity](#message-authentication-and-digest-integrity)
- [Other BFT Consensus Algorithms](#other-bft-consensus-algorithms)
- [Project Structure](#project-structure)
- [Implementation Details](#implementation-details)
  - [Node](#node)
  - [Message](#message)
  - [Log Entry](#log-entry)
  - [Broadcast Model](#broadcast-model)
- [Testing](#testing)
- [Limitations and Production Gaps](#limitations-and-production-gaps)
- [Getting Started](#getting-started)
- [References](#references)

---

## Byzantine Fault Tolerance

A **Byzantine fault** is one of the many failures that plague distributed systems. It describes a situation where nodes do not merely experience such failures as crash or go silent, but actively **lie, send conflicting messages, or behave arbitrarily** perhaps in a bid to subvert the system.
This covers:

- Hardware failures producing corrupt data
- Software bugs causing non-deterministic output
- Deliberately malicious participants (adversarial or compromised nodes)

**Crash fault tolerance (CFT)** — the guarantee provided by algorithms like Raft and Paxos — is insufficient against Byzantine faults because it assumes failures are *fail-stop*: a faulty node either works correctly or stops responding. In open or adversarial environments (blockchains, financial systems, military networks), this assumption does not hold.

**Byzantine Fault Tolerance (BFT)** algorithms guarantee *safety* (all correct nodes agree on the same value) and *liveness* (the system continues to make progress) even when up to $f$ nodes misbehave in any conceivable way, provided there are at least $n \geq 3f + 1$ total nodes.

---

## The pBFT Algorithm

pBFT is a **leader-based, three-phase consensus protocol** for state machine replication. It was the first BFT algorithm practical enough for real systems, reducing the complexity from exponential (in earlier work) to polynomial.

### Safety Guarantee: n ≥ 3f + 1

$$n \geq 3f + 1 \quad \Longrightarrow \quad \text{quorum} = 2f + 1$$

With $n$ nodes and up to $f$ Byzantine faults:

- Any two quorums of size $2f + 1$ share at least one honest node in common. This *quorum intersection* is what prevents two conflicting values from being committed simultaneously.
- The primary (leader) rotates across nodes using a **view number**: `primary = view % n`. When the primary is suspected faulty, a **view-change** increments the view and elects a new primary.

### Phase 1 — Pre-Prepare

The **primary** receives a client request, assigns it a **sequence number** (monotonically increasing), computes its SHA-256 **digest**, and broadcasts a `PRE-PREPARE` message to all replicas.

```
PRE-PREPARE(view, seqNum, digest, request)
```

A replica accepts the `PRE-PREPARE` if:
1. It comes from the legitimate primary for the current view (`nodeID == view % n`).
2. No `PRE-PREPARE` has been accepted for this `(view, seqNum)` pair already.
3. The digest matches the embedded request (`SHA-256(request) == digest`).

On acceptance, the replica transitions to the **Prepare** phase and broadcasts its own `PREPARE` vote.

### Phase 2 — Prepare

Every replica (including the primary) collects `PREPARE` messages from peers. Once a replica has accumulated $2f + 1$ matching `PREPARE` messages for the same `(view, seqNum, digest)` triple, it has the **prepared certificate** — proof that a quorum of nodes agreed the request is legitimate. The replica then transitions to the **Commit** phase and broadcasts a `COMMIT` message.

```
PREPARE(view, seqNum, digest, nodeID)
```

The Prepare phase prevents a Byzantine primary from sending different values to different replicas: if $2f + 1$ nodes have prepared the same digest, no other digest can gather a quorum.

### Phase 3 — Commit

Replicas collect `COMMIT` messages. Once $2f + 1$ matching `COMMIT` votes are gathered, the replica has the **committed certificate**. At this point the request is **finalised** — the block is delivered to the application layer and the state machine executes it.

```
COMMIT(view, seqNum, digest, nodeID)
```

The Commit phase is necessary because Prepare alone does not guarantee that enough replicas will be available to carry a prepared value across a view change. The full three-phase protocol ensures that any value that commits in one view will survive into subsequent views.

### Full Protocol Flow

```
Client          Primary (node 0)         Replica 1           Replica 2           Replica 3
  │                     │                     │                   │                   │
  │──── Request ────────▶                     │                   │                   │
  │                     │                     │                   │                   │
  │             PRE-PREPARE(v,n,d,req) ───────▶───────────────────▶───────────────────▶
  │                     │                     │                   │                   │
  │             ◀── PREPARE(v,n,d) ───────────▶───────────────────▶───────────────────▶
  │                     │   (all replicas exchange PREPARE until 2f+1 votes collected) │
  │                     │                     │                   │                   │
  │             ◀── COMMIT(v,n,d) ────────────▶───────────────────▶───────────────────▶
  │                     │   (all replicas exchange COMMIT until 2f+1 votes collected)  │
  │                     │                     │                   │                   │
  │             ◀── Reply ──────────────────── COMMITTED ─────────▶───────────────────▶
```

### View Change

If a replica suspects the current primary is faulty (e.g. via a timeout), it broadcasts a `VIEW-CHANGE` message with the incremented view number. When a new primary collects $2f + 1$ view-change messages, it broadcasts a `NEW-VIEW` message and resumes consensus in the new view. Sequence numbers from the old view that had reached the prepared state are carried forward into the new view, preserving safety.

This implementation simplifies view-change: calling `TriggerViewChange()` immediately increments the local view and broadcasts it. When another node receives a view with a higher number than its own, it adopts it. A full production implementation would include:
- Timers and timeouts for automatic detection
- Proof-of-misbehaviour certificates
- `NEW-VIEW` messages including all prepared certificates from the old view

### Message Authentication and Digest Integrity

Every `Request` is identified by its **SHA-256 digest**:

```go
func (r *Request) Digest() string {
    b, _ := json.Marshal(r)
    h := sha256.Sum256(b)
    return hex.EncodeToString(h[:])
}
```

The digest travels in every phase message, and each phase handler re-computes and verifies the digest against the stored request before counting a vote. This ensures a Byzantine node cannot alter a request mid-protocol without detection. In a production system, all messages would additionally be signed with the sender's private key (MACs or digital signatures) to prevent impersonation.

---

## Project Structure

```
pBFT Algorithm/
├── pbft.go          # Full protocol implementation
├── pbft_test.go     # Integration test suite
├── .gitignore
└── BiniBFT Whitepaper.pdf
```

---

## Implementation Details

### Node

`Node` is the central struct representing a single replica.

```go
type Node struct {
    id         int              // unique replica identifier
    totalNodes int              // n — total replicas in the network
    faultLimit int              // f = (n-1)/3 — max Byzantine faults tolerated
    view       int              // current view; primary = view % totalNodes
    seqNum     int              // monotonically increasing (primary only)
    log        map[int]*logEntry // per-sequence-number consensus state
    peers      []*Node          // all replicas (including self)
    inbox      chan Message      // inbound message queue
    committed  chan CommittedBlock // finalised blocks delivered to caller
}
```

Each node runs a dedicated goroutine (`run()`) that reads from its `inbox` channel and dispatches messages to the appropriate phase handler.

**Primary election** is deterministic: `primary = view % n`. Node 0 is primary in view 0, node 1 in view 1, and so on. This round-robin rotation ensures that a Byzantine primary can be replaced by incrementing the view.

**Quorum size** is computed as $2f + 1$:

```go
func (n *Node) quorum() int {
    return 2*n.faultLimit + 1
}
```

### Message

All inter-node communication uses a single `Message` struct:

```go
type Message struct {
    Type    MsgType   // PRE-PREPARE | PREPARE | COMMIT | VIEW-CHANGE
    View    int       // current view number
    SeqNum  int       // sequence number for this request
    Digest  string    // SHA-256 of the Request
    NodeID  int       // sender's replica ID
    Request *Request  // only present in PRE-PREPARE
}
```

Keeping a single envelope type simplifies the message loop and makes it straightforward to add fields (e.g. signature) without changing the dispatch logic.

### Log Entry

Each `(seqNum)` gets a `logEntry` tracking its progress through the protocol:

```go
type logEntry struct {
    phase        Phase             // Idle → PrePrepare → Prepare → Commit → Committed
    request      *Request          // the client payload
    prepareVotes map[int]bool      // nodeID → received PREPARE
    commitVotes  map[int]bool      // nodeID → received COMMIT
}
```

Phase transitions are guarded by the node's mutex, ensuring correct vote counting under concurrent message delivery.

### Broadcast Model

In this in-process simulation, `broadcast` delivers a message to every peer's `inbox` channel directly:

```go
func (n *Node) broadcast(msg Message) {
    for _, peer := range n.peers {
        if peer.id == n.id && msg.Type != MsgPrePrepare {
            continue
        }
        peer.Deliver(msg)
    }
    // Self-vote for PREPARE and COMMIT
    if msg.Type == MsgPrepare || msg.Type == MsgCommit {
        n.inbox <- msg
    }
}
```

A node skips delivering `PREPARE`/`COMMIT` to itself via the peer loop and instead injects it directly into its own inbox — this counts the node's own vote while avoiding a double-delivery. In a networked deployment, `broadcast` would be replaced by RPC or message-queue calls.

---

## Testing

Tests are integration tests that spin up full in-process networks and assert end-to-end protocol correctness.

| Test | Network | What it verifies |
|---|---|---|
| `TestBasicConsensus` | 4 nodes (f=1, quorum=3) | All 4 nodes commit the same block for a single transaction; digest matches |
| `TestMultipleTransactions` | 7 nodes (f=2, quorum=5) | Three sequential transactions commit in order; checked on the last (laggiest) replica |
| `TestViewChange` | 4 nodes | After a simulated view-change (node 0 → node 1 as primary), the new primary successfully drives a transaction to commitment on all nodes |
| `TestNonPrimaryReject` | 4 nodes | `Submit` called on a non-primary returns an error — replicas enforce leader authority |
| `TestDigestIntegrity` | (unit) | Identical requests produce identical digests; different requests produce different digests; SHA-256 stability |

`waitCommitted` is a test helper that blocks on the node's `Committed()` channel until the expected sequence number arrives or a deadline expires, providing clean timeout-based assertions without polling.

### Running the Tests

```bash
cd "pBFT Algorithm"
go test ./... -v
```

Expected output shows each phase transition logged per node, culminating in the `✓ COMMITTED` line for every replica.

---

## Limitations and Production Gaps

This implementation faithfully reproduces the core pBFT protocol but intentionally omits several components required for a production system:

| Gap | Description |
|---|---|
| **Message authentication** | Messages are not signed. A real system must use MACs or digital signatures to prevent impersonation of replicas. |
| **View-change completeness** | `TriggerViewChange` is manual. A production node needs a timer that fires when no progress is seen within a timeout window, automatic `NEW-VIEW` messages, and state transfer for out-of-date replicas. |
| **Out-of-order message buffering** | `handlePrepare` drops messages that arrive before the corresponding `PRE-PREPARE`. A robust implementation buffers them and processes on receipt of the pre-prepare. |
| **Checkpointing** | The log grows unboundedly. pBFT uses periodic checkpoints (`CHECKPOINT` messages with a stable certificate) to garbage-collect old log entries. |
| **Network transport** | All communication is in-process via Go channels. Production use requires TCP/gRPC with retry, framing, and TLS. |
| **Client authentication & reply** | Clients are not verified, and replies are not sent back to the client after commitment. |
| **Garbage collection of committed channel** | If the application does not drain `Committed()`, blocks are silently dropped (see the `select { default: }` guard in `handleCommit`). |

---
