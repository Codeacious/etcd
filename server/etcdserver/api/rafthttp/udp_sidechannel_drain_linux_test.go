// Copyright 2026 The etcd Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build linux

package rafthttp

import (
	"context"
	"errors"
	"math"
	"syscall"
	"testing"
	"time"

	"go.etcd.io/raft/v3/raftpb"
)

// queuedOnListener reports whether a datagram is queued on sc's listener,
// without taking it.
func queuedOnListener(t *testing.T, sc *UdpSidechannel) bool {
	t.Helper()
	rc, err := sc.conn.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var n int
	var rerr error
	if err := rc.Control(func(fd uintptr) {
		var b [1]byte
		n, _, rerr = syscall.Recvfrom(int(fd), b[:], syscall.MSG_PEEK|syscall.MSG_DONTWAIT)
	}); err != nil {
		t.Fatal(err)
	}
	if rerr != nil && !errors.Is(rerr, syscall.EAGAIN) {
		t.Fatal(rerr)
	}
	return rerr == nil && n > 0
}

// waitQueued waits for a datagram to reach sc's listener.
func waitQueued(t *testing.T, sc *UdpSidechannel) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for !queuedOnListener(t, sc) {
		if time.Now().After(deadline) {
			t.Fatal("nothing reached the listener")
		}
		time.Sleep(time.Millisecond)
	}
}

// drainAll drains sc's listener until it has read want datagrams.
func drainAll(t *testing.T, sc *UdpSidechannel, want int) {
	t.Helper()
	got := 0
	for deadline := time.Now().Add(time.Second); got < want && time.Now().Before(deadline); {
		got += sc.drainListener()
	}
	if got != want {
		t.Fatalf("drains read %d datagrams, want %d", got, want)
	}
}

// TestListenerReadsAreBatched: one read, blocking or not, takes every queued
// datagram (up to a batch) intact in a single call.
func TestListenerReadsAreBatched(t *testing.T) {
	sc := newDrainTestSidechannel(t)
	send := listenerClient(t, sc)
	check := func(what string, read func(*listenerBatch) int) {
		t.Helper()
		const k = 5
		for i := 0; i < k; i++ {
			send(encodeReadIndexReflection(sc, clientMarker(0xABCD, uint32(i+1)), uint64(100+i)))
		}
		waitQueued(t, sc)
		time.Sleep(10 * time.Millisecond) // let loopback delivery finish
		b := newListenerBatch()
		if n := read(b); n != k {
			t.Fatalf("%s read %d datagrams, want all %d", what, n, k)
		}
		for i := 0; i < k; i++ {
			d := b.datagram(i)
			if len(d) != udpSidechannelMsgLen {
				t.Fatalf("%s datagram %d is %d bytes, want %d", what, i, len(d), udpSidechannelMsgLen)
			}
			if m := decodeSidechannelMsg(d); m.marker != clientMarker(0xABCD, uint32(i+1)) || m.value != uint64(100+i) {
				t.Fatalf("%s datagram %d = %+v", what, i, m)
			}
		}
	}
	check("a blocking read", func(b *listenerBatch) int {
		n, err := sc.readListenerBatch(b)
		if err != nil {
			t.Fatal(err)
		}
		return n
	})
	check("a drain", sc.drainListenerBatch)
	if n := sc.drainListenerBatch(newListenerBatch()); n != 0 {
		t.Fatalf("a drain of an empty listener read %d datagrams", n)
	}
}

// TestDrainDoesNotWaitForReadLoop: readLoop holds the listener's read lock
// while it is parked waiting for a datagram, so a drain going through that lock
// would wait for the next datagram, and here none comes: the read's stamp was
// lost, and its slow-path query is only sent after the drain. The read must
// still reach the slow path and give up at the gate deadline.
func TestDrainDoesNotWaitForReadLoop(t *testing.T) {
	sc := newDrainTestSidechannel(t)
	startLoop(t, sc, sc.readLoop)
	time.Sleep(10 * time.Millisecond) // let readLoop park on the empty listener

	done := make(chan uint64, 1)
	go func() {
		v, _, _ := sc.WaitForReadGate(context.Background(), clientMarker(0xABCD, 0x701))
		done <- v
	}()
	select {
	case v := <-done:
		if v != math.MaxUint64 {
			t.Fatalf("got %d with no stamp sent, want MaxUint64 (forward)", v)
		}
	case <-time.After(20 * ReadGateDeadlineMillis * time.Millisecond):
		t.Fatal("the read hung in its drain behind readLoop's parked read")
	}
}

// TestDrainReleasesReadWithoutReadLoop: a stamp that has reached the listener
// but that readLoop has not read (here readLoop isn't running at all) releases
// its read through the read's own drain: ready at once, with no ask queued and
// nothing left in pending.
func TestDrainReleasesReadWithoutReadLoop(t *testing.T) {
	sc := newDrainTestSidechannel(t)
	send := listenerClient(t, sc)
	marker := clientMarker(0xABCD, 0x101)
	send(encodeReadIndexReflection(sc, marker, 700))
	waitQueued(t, sc)
	if n := sc.readGate.resolved.len(); n != 0 {
		t.Fatalf("resolved holds %d stamps before the read; only its drain may read the listener", n)
	}

	wantDelta(t, "client ready waits", gateWaitsClient.ready, 1, func() {
		wantDelta(t, "client waited waits", gateWaitsClient.waited, 0, func() {
			wantDelta(t, "client deadline waits", gateWaitsClient.deadline, 0, func() {
				v, term, err := sc.WaitForReadGate(context.Background(), marker)
				if err != nil || v != 700 || term != uint64(testTerm) {
					t.Fatalf("got (%d, term %d, %v), want the drained stamp (700, term %d)", v, term, err, testTerm)
				}
			})
		})
	})
	if n := len(sc.readGate.pendingMarkers); n != 0 {
		t.Fatalf("%d asks queued; the read took the slow path", n)
	}
	if n := pendingCount(sc); n != 0 {
		t.Fatalf("%d reads registered in pending", n)
	}
	if queuedOnListener(t, sc) {
		t.Fatal("the stamp is still queued on the listener")
	}
}

// TestDrainDropsServerNamespaceReflection is the SAFE-7 aliasing repro on the
// drain path: a reflection whose marker has a zero upper half equals the marker
// minted for a waiting marker-less read. A drain that finds it must drop it
// whole, as readLoop does: the read is not released by it (with no query loop
// running, it gives up and forwards), and nothing is parked in resolved.
func TestDrainDropsServerNamespaceReflection(t *testing.T) {
	sc := newDrainTestSidechannel(t)
	send := listenerClient(t, sc)

	done := make(chan uint64, 1)
	go func() {
		v, _, err := sc.WaitForReadGate(context.Background(), 0)
		if err != nil {
			t.Errorf("gate errored: %v", err)
		}
		done <- v
	}()
	minted := waitPendingMarker(t, sc)
	send(encodeReadIndexReflection(sc, minted, 100))
	waitQueued(t, sc)
	drainAll(t, sc, 1)

	if n := sc.readGate.resolved.len(); n != 0 {
		t.Fatalf("resolved holds %d stamps from a server-namespace marker, want 0", n)
	}
	select {
	case v := <-done:
		if v != math.MaxUint64 {
			t.Fatalf("marker-less read released at %d by a drained server-namespace reflection, want MaxUint64 (forward)", v)
		}
	case <-time.After(4 * ReadGateDeadlineMillis * time.Millisecond):
		t.Fatal("read neither released nor gave up")
	}
}

// TestDrainDropsOtherIncarnationQueryReply is the SAFE-3 repro on the drain
// path: replies to an earlier instance's queries release none of this
// instance's batches when a drain finds them, whatever their sequence, and
// never reach updateSwitchIndex. This instance's own reply, drained the same
// way, does release the batch, so the drain does handle query replies.
func TestDrainDropsOtherIncarnationQueryReply(t *testing.T) {
	sc := newDrainTestSidechannel(t)
	sc.readGate.batchIncarnation = testIncarnation
	send := listenerClient(t, sc)

	ch := make(chan switchStamp, 1)
	const read = uint64(0xBEEF03)
	sc.readGate.pending.Store(read, ch)
	own := batchMarker(testIncarnation, 7)
	sc.readGate.pendingBatches = []pendingMarkerBatch{{localMarker: own, markers: []uint64{read}}}

	for _, stale := range []uint64{
		5000,                                 // the pre-fix shape: incarnation 0, sequence ahead
		batchMarker(testIncarnation+1, 5000), // another incarnation, sequence ahead
		batchMarker(testIncarnation+1, 7),    // another incarnation, same sequence
	} {
		send(encodeQueryReply(sc, stale, 900))
		waitQueued(t, sc)
		drainAll(t, sc, 1)
	}
	if len(ch) != 0 {
		t.Fatal("a drained reply from another incarnation released the read")
	}
	if n := len(sc.readGate.pendingBatches); n != 1 {
		t.Fatalf("pendingBatches = %d, want the batch still queued", n)
	}
	if got := sc.LatestSwitchIndex(); got != 0 {
		t.Fatalf("latest switch index %d: a reply from another incarnation reached updateSwitchIndex", got)
	}

	send(encodeQueryReply(sc, own, 1200))
	waitQueued(t, sc)
	drainAll(t, sc, 1)
	select {
	case got := <-ch:
		if got.index != 1200 || got.term != testTerm {
			t.Fatalf("released at %+v, want this instance's answer 1200 in term %d", got, testTerm)
		}
	default:
		t.Fatal("this instance's own reply, drained, did not release the batch")
	}
}

// TestDrainRelaysPathReplies: what a drain finds that is not read-gate traffic
// (here a write reply on peer 2's path, which reached the listener because the
// path has no connected socket) is not handled on the read's goroutine but by
// relayLoop, which credits it as readLoop would have. Read-gate traffic in the
// same batch is still handled by the drain itself.
func TestDrainRelaysPathReplies(t *testing.T) {
	sc := newDrainTestSidechannel(t)
	lr := newRecRaft()
	sc.raft = lr
	addRefreshTestPeer(sc, 2)
	sc.highWater = 1000
	send := listenerClient(t, sc)

	marker := clientMarker(0xABCD, 0x501)
	send(encodeAskAckIndexResp(sc, 2, 300), encodeReadIndexReflection(sc, marker, 700))
	waitQueued(t, sc)
	drainAll(t, sc, 2)

	if got, ok := sc.readGate.resolved.load(marker); !ok || got.index != 700 {
		t.Fatalf("the drained stamp was not handled inline: %+v, %v", got, ok)
	}
	if n := len(sc.relayc); n != 1 {
		t.Fatalf("relay queue holds %d datagrams, want the path reply", n)
	}
	lr.none(t, 10*time.Millisecond) // the drain credited nothing itself

	startLoop(t, sc, sc.relayLoop)
	c := lr.next(t)
	if c.m.Type != raftpb.MsgAskAckIndexResp || c.m.From != 2 || c.m.Index != 300 || c.m.LogTerm != uint64(testTerm) {
		t.Fatalf("relayed credit %+v, want peer 2's reply at 300 in term %d", c.m, testTerm)
	}
	lr.none(t, 10*time.Millisecond)
}

// TestReadyStampSkipsPendingAndDrain pins the fast path: a client stamp already
// in resolved is claimed at once, without registering in pending and without
// draining the listener.
func TestReadyStampSkipsPendingAndDrain(t *testing.T) {
	sc := newDrainTestSidechannel(t)
	send := listenerClient(t, sc)
	marker := clientMarker(0xABCD, 0x601)
	sc.handleUdpSidechannelMsg(encodeReadIndexReflection(sc, marker, 700), nil) // as readLoop would
	// Registering in pending would replace this sentinel, and claiming the
	// stamp afterwards would delete the entry.
	sentinel := make(chan switchStamp, 1)
	sc.readGate.pending.Store(marker, sentinel)
	// A drain would take this.
	send(encodeReadIndexReflection(sc, clientMarker(0xABCD, 0x602), 800))
	waitQueued(t, sc)

	wantDelta(t, "client ready waits", gateWaitsClient.ready, 1, func() {
		v, _, err := sc.WaitForReadGate(context.Background(), marker)
		if err != nil || v != 700 {
			t.Fatalf("got (%d, %v), want the ready stamp 700", v, err)
		}
	})
	if v, ok := sc.readGate.pending.Load(marker); !ok || v.(chan switchStamp) != sentinel {
		t.Fatal("the read registered in pending; a ready stamp is claimed without it")
	}
	if !queuedOnListener(t, sc) {
		t.Fatal("the read drained the listener; a ready stamp returns before any drain")
	}
	if n := len(sc.readGate.pendingMarkers); n != 0 {
		t.Fatalf("%d asks queued", n)
	}
}
