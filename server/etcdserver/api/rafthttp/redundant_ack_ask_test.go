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
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	"go.etcd.io/etcd/client/pkg/v3/types"
	stats "go.etcd.io/etcd/server/v3/etcdserver/api/v2stats"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

// Redundant ack asks (raft.IsRedundantAckAsk) are mirrored to the switch like
// any ask, then never sent to the holder: the stream writer drops them after
// its tap, and the pipeline fallback, which has no tap, drops them on pick.

// flushRecorder is an outgoing connection that records how many bytes were
// written and how many of them a Flush covered.
type flushRecorder struct {
	mu        sync.Mutex
	written   int
	flushedAt int
	closeOnce sync.Once
	closed    chan struct{}
}

func newFlushRecorder() *flushRecorder { return &flushRecorder{closed: make(chan struct{})} }

func (f *flushRecorder) Write(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.written += len(p)
	return len(p), nil
}

func (f *flushRecorder) Flush() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.flushedAt = f.written
}

func (f *flushRecorder) Close() error {
	f.closeOnce.Do(func() { close(f.closed) })
	return nil
}

func (f *flushRecorder) state() (written, flushedAt int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.written, f.flushedAt
}

// encodedSize is what the message stream's encoder writes for m.
func encodedSize(m raftpb.Message) int { return 8 + m.Size() }

func redundantAsk() raftpb.Message {
	return raftpb.Message{Type: raftpb.MsgAskAckIndex, From: 1, To: 2, Term: 1, Reject: true}
}

func unmarkedAsk() raftpb.Message {
	return raftpb.Message{Type: raftpb.MsgAskAckIndex, From: 1, To: 2, Term: 1}
}

// startTappedWriter starts a message-stream writer to peer 2 whose tap is a
// socket-free sidechannel that knows peer 2, and queues msgs before attaching
// a connection, so the writer finds each one with the rest still queued.
func startTappedWriter(t *testing.T, msgs ...raftpb.Message) (*flushRecorder, *UdpSidechannel) {
	t.Helper()
	lg := zaptest.NewLogger(t)
	sw := startStreamWriter(lg, types.ID(1), types.ID(2), newPeerStatus(lg, types.ID(1), types.ID(2)), &stats.FollowerStats{}, &fakeRaft{})
	t.Cleanup(sw.stop)
	sc := newRefreshTestSidechannel(t)
	addRefreshTestPeer(sc, 2)
	sw.udpSideC = sc
	for _, m := range msgs {
		sw.msgc <- m
	}
	conn := newFlushRecorder()
	sw.attach(&outgoingConn{t: streamTypeMessage, Writer: conn, Flusher: conn, Closer: conn})
	return conn, sc
}

func requireMirrored(t *testing.T, sc *UdpSidechannel, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		select {
		case <-sc.out:
		case <-time.After(time.Second):
			t.Fatalf("ask %d was not mirrored to the switch", i+1)
		}
	}
}

// TestStreamWriterDropsRedundantAckAsk: a marked ask is mirrored but not
// written. It was the last one queued, so the message batched ahead of it is
// flushed at once rather than at the next link heartbeat.
func TestStreamWriterDropsRedundantAckAsk(t *testing.T) {
	m1 := raftpb.Message{Type: raftpb.MsgHeartbeat, From: 1, To: 2, Term: 1}
	conn, sc := startTappedWriter(t, m1, redundantAsk())
	requireMirrored(t, sc, 1)
	want := encodedSize(m1)
	require.Eventually(t, func() bool {
		w, f := conn.state()
		return w == want && f == want
	}, 500*time.Millisecond, 5*time.Millisecond, "only the heartbeat is written, and it is flushed")
}

// TestStreamWriterSendsUnmarkedAckAsk: an unmarked ask is mirrored and written;
// only the marked one is dropped.
func TestStreamWriterSendsUnmarkedAckAsk(t *testing.T) {
	conn, sc := startTappedWriter(t, redundantAsk(), unmarkedAsk())
	requireMirrored(t, sc, 2)
	want := encodedSize(unmarkedAsk())
	require.Eventually(t, func() bool {
		w, f := conn.state()
		return w == want && f == want
	}, 500*time.Millisecond, 5*time.Millisecond, "only the unmarked ask is written")
}

// unreachableCounter counts ReportUnreachable calls.
type unreachableCounter struct {
	fakeRaft
	mu sync.Mutex
	n  int
}

func (u *unreachableCounter) ReportUnreachable(uint64) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.n++
}

func (u *unreachableCounter) count() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.n
}

// TestPeerPipelineDropsRedundantAckAsk: with both streams down, asks go to the
// pipeline. A marked one is dropped before it, so a full pipeline queue doesn't
// report the peer unreachable; an unmarked one still takes the old path.
func TestPeerPipelineDropsRedundantAckAsk(t *testing.T) {
	lg := zaptest.NewLogger(t)
	r := &unreachableCounter{}
	p := &peer{
		lg:             lg,
		localID:        types.ID(1),
		id:             types.ID(2),
		r:              r,
		status:         newPeerStatus(lg, types.ID(1), types.ID(2)),
		msgAppV2Writer: &streamWriter{},
		writer:         &streamWriter{},
		// Unbuffered and unread: the queue is full.
		pipeline: &pipeline{msgc: make(chan raftpb.Message)},
	}
	_, picked := p.pick(redundantAsk())
	require.Equal(t, pipelineMsg, picked)

	p.send(redundantAsk())
	require.Zero(t, r.count(), "a marked ask is dropped before the pipeline")
	p.send(unmarkedAsk())
	require.Equal(t, 1, r.count(), "control: an unmarked ask meets the full pipeline")
	require.True(t, raft.IsRedundantAckAsk(redundantAsk()))
}
