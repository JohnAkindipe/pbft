// pbft.go - Practical Byzantine Fault Tolerance consensus implementation
// Based on: Castro & Liskov, "Practical Byzantine Fault Tolerance", MIT 1999
// As referenced in the BiniBFT whitepaper (BiniWorld Innovations / Hyperledger, 2024)
//
// Three-phase protocol: Pre-prepare → Prepare → Commit
// Tolerates up to f Byzantine faults with n >= 3f+1 nodes.

package pbft

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"
)

// -----------------------------------------------------------------------
// Types & constants
// -----------------------------------------------------------------------

// Phase represents the current consensus phase for a given sequence number.
type Phase int

const (
	PhaseIdle       Phase = iota
	PhasePrePrepare       // primary has broadcast the proposal
	PhasePrepare          // node has sent its PREPARE vote
	PhaseCommit           // node has sent its COMMIT vote
	PhaseCommitted        // consensus reached — block finalised
)

// MsgType identifies each message flowing through the protocol.
type MsgType string

const (
	MsgPrePrepare MsgType = "PRE-PREPARE"
	MsgPrepare    MsgType = "PREPARE"
	MsgCommit     MsgType = "COMMIT"
	MsgViewChange MsgType = "VIEW-CHANGE"
)

// -----------------------------------------------------------------------
// Message structures
// -----------------------------------------------------------------------

// Request is a client transaction payload.
type Request struct {
	ClientID  string    `json:"client_id"`
	Timestamp time.Time `json:"timestamp"`
	Data      []byte    `json:"data"`
}

// Digest returns a SHA-256 hex string over the serialised request.
func (r *Request) Digest() string {
	b, _ := json.Marshal(r)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

// Message is the envelope sent between nodes.
type Message struct {
	Type     MsgType `json:"type"`
	View     int     `json:"view"`      // current view number (increments on view-change)
	SeqNum   int     `json:"seq_num"`   // monotonically increasing sequence number
	Digest   string  `json:"digest"`    // SHA-256 of the Request
	NodeID   int     `json:"node_id"`   // sender
	Request  *Request `json:"request,omitempty"` // only in PRE-PREPARE
}

// -----------------------------------------------------------------------
// Log entry — tracks per-(view, seqNum) state on each node
// -----------------------------------------------------------------------

type logEntry struct {
	phase        Phase
	request      *Request
	prepareVotes map[int]bool // nodeID → received
	commitVotes  map[int]bool
}

func newLogEntry(req *Request) *logEntry {
	return &logEntry{
		phase:        PhasePrePrepare,
		request:      req,
		prepareVotes: make(map[int]bool),
		commitVotes:  make(map[int]bool),
	}
}

// -----------------------------------------------------------------------
// Node
// -----------------------------------------------------------------------

// Node represents a single replica in the pBFT network.
type Node struct {
	mu sync.Mutex

	id        int
	totalNodes int       // n  (must satisfy n >= 3f+1)
	faultLimit int       // f  = (n-1)/3
	view       int       // current view; primary = view % n
	seqNum     int       // next sequence number (primary only)

	log     map[int]*logEntry // seqNum → state
	peers   []*Node           // direct references (in-process simulation)
	inbox   chan Message

	committed chan CommittedBlock // delivered to application layer
}

// CommittedBlock is the result handed to the caller when consensus is reached.
type CommittedBlock struct {
	SeqNum    int
	View      int
	Request   *Request
	Digest    string
	Timestamp time.Time
}

// NewNode creates a replica. Call SetPeers after creating all nodes.
func NewNode(id, totalNodes int) *Node {
	f := (totalNodes - 1) / 3
	n := &Node{
		id:         id,
		totalNodes: totalNodes,
		faultLimit: f,
		log:        make(map[int]*logEntry),
		inbox:      make(chan Message, 256),
		committed:  make(chan CommittedBlock, 64),
	}
	return n
}

// SetPeers wires the node to every other replica (including itself for simplicity).
func (n *Node) SetPeers(peers []*Node) {
	n.peers = peers
}

// Committed returns the channel on which finalised blocks are delivered.
func (n *Node) Committed() <-chan CommittedBlock { 
	return n.committed 
}

// IsPrimary returns true when this node is the current view's primary.
func (n *Node) IsPrimary() bool {
	return n.id == n.view%n.totalNodes
}

// quorum is the minimum number of matching votes required (2f+1).
func (n *Node) quorum() int { 
	return 2*n.faultLimit + 1 
}

// -----------------------------------------------------------------------
// Public API
// -----------------------------------------------------------------------

// Start begins the message-processing loop.
func (n *Node) Start() {
	go n.run()
}

// Submit enqueues a client request on the primary. Non-primaries should
// forward to the primary in a real implementation; here we keep it simple.
func (n *Node) Submit(req *Request) error {
	if !n.IsPrimary() {
		return fmt.Errorf("node %d is not the primary for view %d", n.id, n.view)
	}
	n.mu.Lock()
	n.seqNum++
	seq := n.seqNum
	n.mu.Unlock()

	msg := Message{
		Type:    MsgPrePrepare,
		View:    n.view,
		SeqNum:  seq,
		Digest:  req.Digest(),
		NodeID:  n.id,
		Request: req,
	}
	n.broadcast(msg)
	return nil
}

// -----------------------------------------------------------------------
// Internal message loop
// -----------------------------------------------------------------------

func (n *Node) run() {
	for msg := range n.inbox {
		switch msg.Type {
		case MsgPrePrepare:
			n.handlePrePrepare(msg)
		case MsgPrepare:
			n.handlePrepare(msg)
		case MsgCommit:
			n.handleCommit(msg)
		case MsgViewChange:
			n.handleViewChange(msg)
		}
	}
}

// Deliver pushes a message into this node's inbox (called by peers).
func (n *Node) Deliver(msg Message) {
	n.inbox <- msg
}

// -----------------------------------------------------------------------
// Phase handlers
// -----------------------------------------------------------------------

// handlePrePrepare — executed by every non-primary replica.
//
// Acceptance rules (from the original pBFT paper):
//  1. The message comes from the primary for the current view.
//  2. We have not already accepted a PRE-PREPARE for this (view, seqNum).
//  3. The digest matches the embedded request.
func (n *Node) handlePrePrepare(msg Message) {
	n.mu.Lock()
	defer n.mu.Unlock()

	// Rule 1 — must come from the current primary.
	if msg.NodeID != n.view%n.totalNodes {
		log.Printf("[node %d] PRE-PREPARE from non-primary %d — ignored", n.id, msg.NodeID)
		return
	}
	// Rule 2 — no duplicate.
	if _, exists := n.log[msg.SeqNum]; exists {
		log.Printf("[node %d] duplicate PRE-PREPARE for seq %d — ignored", n.id, msg.SeqNum)
		return
	}
	// Rule 3 — digest integrity.
	if msg.Request == nil || msg.Request.Digest() != msg.Digest {
		log.Printf("[node %d] PRE-PREPARE digest mismatch for seq %d — ignored", n.id, msg.SeqNum)
		return
	}

	n.log[msg.SeqNum] = newLogEntry(msg.Request)
	log.Printf("[node %d] PRE-PREPARE accepted  view=%d seq=%d digest=%s…",
		n.id, msg.View, msg.SeqNum, msg.Digest[:8])

	// Advance to Prepare phase: broadcast PREPARE.
	prepare := Message{
		Type:   MsgPrepare,
		View:   n.view,
		SeqNum: msg.SeqNum,
		Digest: msg.Digest,
		NodeID: n.id,
	}
	n.log[msg.SeqNum].phase = PhasePrepare
	go n.broadcast(prepare)
}

// handlePrepare — collect 2f+1 matching PREPARE messages then send COMMIT.
func (n *Node) handlePrepare(msg Message) {
	n.mu.Lock()
	defer n.mu.Unlock()

	entry, ok := n.log[msg.SeqNum]
	if !ok {
		// May arrive before our own PRE-PREPARE (network reorder); drop for now.
		// A production implementation would buffer out-of-order messages.
		return
	}
	if entry.phase >= PhaseCommit {
		return // already advanced
	}
	if entry.request.Digest() != msg.Digest {
		log.Printf("[node %d] PREPARE digest mismatch seq=%d — ignored", n.id, msg.SeqNum)
		return
	}

	entry.prepareVotes[msg.NodeID] = true
	log.Printf("[node %d] PREPARE from %d  seq=%d  votes=%d/%d",
		n.id, msg.NodeID, msg.SeqNum, len(entry.prepareVotes), n.quorum())

	if len(entry.prepareVotes) >= n.quorum() && entry.phase == PhasePrepare {
		entry.phase = PhaseCommit
		commit := Message{
			Type:   MsgCommit,
			View:   n.view,
			SeqNum: msg.SeqNum,
			Digest: msg.Digest,
			NodeID: n.id,
		}
		log.Printf("[node %d] quorum reached — sending COMMIT seq=%d", n.id, msg.SeqNum)
		go n.broadcast(commit)
	}
}

// handleCommit — collect 2f+1 COMMIT messages then finalise the block.
func (n *Node) handleCommit(msg Message) {
	n.mu.Lock()
	defer n.mu.Unlock()

	entry, ok := n.log[msg.SeqNum]
	if !ok {
		return
	}
	if entry.phase == PhaseCommitted {
		return
	}
	if entry.request.Digest() != msg.Digest {
		log.Printf("[node %d] COMMIT digest mismatch seq=%d — ignored", n.id, msg.SeqNum)
		return
	}

	entry.commitVotes[msg.NodeID] = true
	log.Printf("[node %d] COMMIT  from %d  seq=%d  votes=%d/%d",
		n.id, msg.NodeID, msg.SeqNum, len(entry.commitVotes), n.quorum())

	if len(entry.commitVotes) >= n.quorum() && entry.phase == PhaseCommit {
		entry.phase = PhaseCommitted
		block := CommittedBlock{
			SeqNum:    msg.SeqNum,
			View:      msg.View,
			Request:   entry.request,
			Digest:    msg.Digest,
			Timestamp: time.Now(),
		}
		log.Printf("[node %d] ✓ COMMITTED  seq=%d digest=%s…", n.id, msg.SeqNum, msg.Digest[:8])
		// Non-blocking send — application reads from Committed() channel.
		select {
		case n.committed <- block:
		default:
			log.Printf("[node %d] committed channel full — dropping block seq=%d", n.id, msg.SeqNum)
		}
	}
}

// -----------------------------------------------------------------------
// View-change (simplified)
// -----------------------------------------------------------------------

// TriggerViewChange initiates a view-change when the primary is suspected faulty.
// A full implementation would include a timer, proof-of-misbehaviour, and new-view
// messages; this version just increments the local view so tests can exercise it.
func (n *Node) TriggerViewChange() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.view++
	log.Printf("[node %d] view-change → view %d  new primary=%d", n.id, n.view, n.view%n.totalNodes)
	msg := Message{
		Type:   MsgViewChange,
		View:   n.view,
		NodeID: n.id,
	}
	go n.broadcast(msg)
}

func (n *Node) handleViewChange(msg Message) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if msg.View > n.view {
		n.view = msg.View
		log.Printf("[node %d] adopted view %d from node %d", n.id, n.view, msg.NodeID)
	}
}

// -----------------------------------------------------------------------
// Helpers
// -----------------------------------------------------------------------

func (n *Node) broadcast(msg Message) {
	for _, peer := range n.peers {
		// Skip self for PREPARE/COMMIT to avoid double-counting own vote.
		// For PRE-PREPARE, the primary also needs to create its own log entry.
		if peer.id == n.id && msg.Type != MsgPrePrepare {
			continue
		}
		peer.Deliver(msg)
	}
	// Always count own vote for PREPARE and COMMIT.
	if msg.Type == MsgPrepare || msg.Type == MsgCommit {
		n.inbox <- msg
	}
}
