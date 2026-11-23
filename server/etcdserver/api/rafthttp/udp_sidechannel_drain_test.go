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

package rafthttp

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"go.uber.org/zap"

	"go.etcd.io/etcd/client/pkg/v3/types"
)

// newDrainTestSidechannel is newRefreshTestSidechannel with the listener set
// up for batched reads and drains, and a relay queue. No loop runs until the
// test starts one (startLoop), so only the test, a drain or a loop it started
// reads the listener.
func newDrainTestSidechannel(t *testing.T) *UdpSidechannel {
	t.Helper()
	sc := newRefreshTestSidechannel(t)
	sc.lio = newListenerIO(sc.conn)
	sc.relayc = make(chan [udpSidechannelMsgLen]byte, relayQueueLen)
	sc.stopc = make(chan struct{})
	return sc
}

// startLoop runs one of sc's loops until the test ends, and waits for it to
// exit (cancelling sc's context and closing its listener) before the test's
// earlier cleanups run.
func startLoop(t *testing.T, sc *UdpSidechannel, loop func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		loop()
	}()
	t.Cleanup(func() {
		sc.cancel()
		sc.conn.Close()
		<-done
	})
}

// listenerClient returns a function sending datagrams to sc's listener, as the
// switch forwards stamps and reflects query replies to it.
func listenerClient(t *testing.T, sc *UdpSidechannel) func(datagrams ...[]byte) {
	t.Helper()
	c, err := net.DialUDP("udp", nil, sc.conn.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatalf("dial listener: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	return func(datagrams ...[]byte) {
		for _, d := range datagrams {
			if _, err := c.Write(d); err != nil {
				t.Errorf("send to listener: %v", err)
			}
		}
	}
}

func pendingCount(sc *UdpSidechannel) (n int) {
	sc.readGate.pending.Range(func(_, _ any) bool {
		n++
		return true
	})
	return n
}

// clientMarker is a client-namespace marker (nonzero upper half).
func clientMarker(ns uint32, seq uint32) uint64 { return uint64(ns)<<32 | uint64(seq) }

// TestConcurrentGateReadsClaimTheirOwnStamps runs many reads at once against a
// real sidechannel (readLoop, relayLoop and the query loop running), each with
// its own stamp sent to the listener before, during or after the read starts.
// readLoop and the reads' drains then compete for the listener. Every read must
// get its own stamp, none may wait out the deadline, and no stamp may be left
// over: a datagram handled twice would leave its stamp parked in resolved.
func TestConcurrentGateReadsClaimTheirOwnStamps(t *testing.T) {
	sc := NewUdpSidechannel(types.ID(1), "127.0.0.1", 0, 0, nil, zap.NewNop())
	if sc == nil {
		t.Fatal("no sidechannel")
	}
	t.Cleanup(sc.Stop)
	sc.conn.SetReadBuffer(1 << 20) // best effort; each round's burst is small anyway
	send := listenerClient(t, sc)

	const rounds, readers = 8, 64
	deadlineBefore := testutil.ToFloat64(gateWaitsClient.deadline)
	for r := 0; r < rounds; r++ {
		var wg sync.WaitGroup
		errs := make(chan string, readers)
		for i := 0; i < readers; i++ {
			marker := clientMarker(0xC0FFEE00+uint32(r), uint32(i+1))
			value := uint64(r*readers + i + 1)
			stamp := encodeReadIndexReflection(sc, marker, value)
			wg.Add(1)
			go func() {
				defer wg.Done()
				switch i % 3 {
				case 0: // the stamp is sent before the read starts
					send(stamp)
				case 1: // the stamp races the read
					go send(stamp)
				case 2: // the stamp is sent while the read waits
					go func() {
						time.Sleep(time.Duration(i%4) * 500 * time.Microsecond)
						send(stamp)
					}()
				}
				got, term, err := sc.WaitForReadGate(context.Background(), marker)
				if err != nil || got != value || term != uint64(testTerm) {
					errs <- fmt.Sprintf("read %#x got (%d, term %d, %v), want its own stamp (%d, term %d)",
						marker, got, term, err, value, testTerm)
				}
			}()
		}
		wg.Wait()
		close(errs)
		for e := range errs {
			t.Error(e)
		}
	}
	if d := testutil.ToFloat64(gateWaitsClient.deadline) - deadlineBefore; d != 0 {
		t.Errorf("%v reads waited out the gate deadline", d)
	}
	if n := sc.readGate.resolved.len(); n != 0 {
		t.Errorf("resolved holds %d stamps after every read claimed its own; a datagram was handled twice", n)
	}
	if n := pendingCount(sc); n != 0 {
		t.Errorf("%d reads left registered in pending", n)
	}
}

// TestReadLoopHandlesEveryDatagramOfABatch: datagrams queued before readLoop
// runs come back from one batched read (on Linux), and every one of them is
// handled, not just the first.
func TestReadLoopHandlesEveryDatagramOfABatch(t *testing.T) {
	sc := newDrainTestSidechannel(t)
	send := listenerClient(t, sc)
	const k = 20
	for i := 0; i < k; i++ {
		send(encodeReadIndexReflection(sc, clientMarker(0xABCD, uint32(i+1)), uint64(100+i)))
	}
	time.Sleep(10 * time.Millisecond) // let loopback delivery finish, so one read takes them all
	startLoop(t, sc, sc.readLoop)

	deadline := time.Now().Add(2 * time.Second)
	for sc.readGate.resolved.len() < k && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	for i := 0; i < k; i++ {
		got, ok := sc.readGate.resolved.load(clientMarker(0xABCD, uint32(i+1)))
		if !ok || got.index != uint64(100+i) {
			t.Errorf("stamp %d: got %+v, %v; want index %d", i+1, got, ok, 100+i)
		}
	}
}

// TestRelayNeverBlocksTheRead: a full relay queue drops, it never parks the
// read that drained the datagram.
func TestRelayNeverBlocksTheRead(t *testing.T) {
	sc := newDrainTestSidechannel(t)
	d := encodeAskAckIndexResp(sc, 2, 300)
	for i := 0; i < relayQueueLen; i++ {
		sc.relay(d)
	}
	done := make(chan struct{})
	go func() {
		sc.relay(d)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("relay blocked on a full queue")
	}
	if sc.relayDropped != 1 {
		t.Fatalf("relayDropped = %d, want 1", sc.relayDropped)
	}
}
