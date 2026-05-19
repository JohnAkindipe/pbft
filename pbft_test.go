// pbft_test.go — integration tests for the pBFT consensus implementation.
package pbft

import (
	"fmt"
	"testing"
	"time"
)

// -----------------------------------------------------------------------
// Helpers
// -----------------------------------------------------------------------

// makeNetwork creates n nodes, wires them together, and starts each one.
func makeNetwork(n int) []*Node {
	nodes := make([]*Node, n)
	for i := range nodes {
		nodes[i] = NewNode(i, n)
	}
	for _, nd := range nodes {
		nd.SetPeers(nodes)
		nd.Start()
	}
	return nodes
}

func newReq(clientID, data string) *Request {
	return &Request{
		ClientID:  clientID,
		Timestamp: time.Now(),
		Data:      []byte(data),
	}
}

// waitCommitted blocks until node nd commits a block with the given seqNum,
// or returns an error after timeout.
func waitCommitted(nd *Node, seqNum int, timeout time.Duration) (*CommittedBlock, error) {
	deadline := time.After(timeout)
	for {
		select {
		case blk := <-nd.Committed():
			if blk.SeqNum == seqNum {
				return &blk, nil
			}
		case <-deadline:
			return nil, fmt.Errorf("timeout waiting for seq %d on node %d", seqNum, nd.id)
		}
	}
}

// -----------------------------------------------------------------------
// Tests
// -----------------------------------------------------------------------

// TestBasicConsensus verifies that a 4-node network (f=1) reaches consensus
// on a single transaction submitted to the primary.
func TestBasicConsensus(t *testing.T) {
	nodes := makeNetwork(4) // n=4 → f=1, quorum=3

	primary := nodes[0]
	if !primary.IsPrimary() {
		t.Fatal("node 0 should be primary for view 0")
	}

	req := newReq("client-1", "transfer: alice → bob, 50 USD")
	if err := primary.Submit(req); err != nil {
		t.Fatalf("Submit failed: %v", err)
	}

	// Every node should commit seq=1.
	for _, nd := range nodes {
		blk, err := waitCommitted(nd, 1, 3*time.Second)
		if err != nil {
			t.Errorf("node %d: %v", nd.id, err)
			continue
		}
		if blk.Digest != req.Digest() {
			t.Errorf("node %d: digest mismatch got=%s want=%s", nd.id, blk.Digest, req.Digest())
		}
		t.Logf("node %d committed seq=%d digest=%s…", nd.id, blk.SeqNum, blk.Digest[:8])
	}
}

// TestMultipleTransactions checks that a sequence of requests commits in order.
func TestMultipleTransactions(t *testing.T) {
	nodes := makeNetwork(7) // n=7 → f=2, quorum=5
	primary := nodes[0]

	txs := []string{
		"vote: candidate-A",
		"vote: candidate-B",
		"vote: candidate-A",
	}

	var reqs []*Request
	for _, data := range txs {
		r := newReq("voter", data)
		reqs = append(reqs, r)
		if err := primary.Submit(r); err != nil {
			t.Fatalf("Submit failed: %v", err)
		}
		time.Sleep(20 * time.Millisecond) // small gap to preserve ordering
	}

	// Check the last replica (most likely to lag) commits all three.
	last := nodes[len(nodes)-1]
	for i, r := range reqs {
		blk, err := waitCommitted(last, i+1, 4*time.Second)
		if err != nil {
			t.Errorf("tx %d: %v", i+1, err)
			continue
		}
		if blk.Digest != r.Digest() {
			t.Errorf("tx %d digest mismatch", i+1)
		}
		t.Logf("tx %d committed on node %d", blk.SeqNum, last.id)
	}
}

// TestViewChange verifies that after a view-change the new primary can
// process transactions and all nodes commit them.
func TestViewChange(t *testing.T) {
	nodes := makeNetwork(4)

	// Simulate primary (node 0) going offline — trigger view-change from node 1.
	nodes[1].TriggerViewChange()
	time.Sleep(50 * time.Millisecond) // let view-change propagate

	// New primary should be node 1 (view=1 % 4 = 1).
	newPrimary := nodes[1]
	if !newPrimary.IsPrimary() {
		t.Fatalf("node 1 should be primary after view-change, view=%d", newPrimary.view)
	}

	req := newReq("client-2", "health record update: patient #42")
	if err := newPrimary.Submit(req); err != nil {
		t.Fatalf("Submit on new primary failed: %v", err)
	}

	for _, nd := range nodes {
		blk, err := waitCommitted(nd, 1, 3*time.Second)
		if err != nil {
			t.Errorf("node %d after view-change: %v", nd.id, err)
			continue
		}
		t.Logf("node %d committed seq=%d in view=%d", nd.id, blk.SeqNum, blk.View)
	}
}

// TestNonPrimaryReject ensures that Submit fails on a non-primary node.
func TestNonPrimaryReject(t *testing.T) {
	nodes := makeNetwork(4)
	if err := nodes[1].Submit(newReq("rogue", "exploit")); err == nil {
		t.Error("expected error when submitting to non-primary, got nil")
	} else {
		t.Logf("correctly rejected: %v", err)
	}
}

// TestDigestIntegrity checks that the per-request digest is stable and unique.
func TestDigestIntegrity(t *testing.T) {
	r1 := newReq("a", "hello")
	r2 := newReq("a", "hello")
	r2.Timestamp = r1.Timestamp // force identical content

	if r1.Digest() != r2.Digest() {
		t.Error("identical requests should produce identical digests")
	}

	r3 := newReq("a", "world")
	r3.Timestamp = r1.Timestamp
	if r1.Digest() == r3.Digest() {
		t.Error("different requests should produce different digests")
	}
}
