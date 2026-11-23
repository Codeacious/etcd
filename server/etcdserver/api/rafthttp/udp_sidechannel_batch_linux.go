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
	"net"
	"syscall"

	"golang.org/x/net/ipv4"
)

const (
	// listenerBatchLen is how many datagrams one listener read takes at most.
	listenerBatchLen = 32
	// listenerBufLen is the receive buffer per datagram. Sidechannel datagrams
	// are udpSidechannelMsgLen bytes, and only that prefix of a longer one is
	// ever decoded.
	listenerBufLen = 256
)

// listenerIO reads the listener socket with recvmmsg(2), many datagrams per
// system call.
type listenerIO struct {
	// blocking is readLoop's: it parks until a datagram is queued, then takes
	// up to a batch.
	blocking *ipv4.PacketConn
	// nonblocking is the drains': one MSG_DONTWAIT recvmmsg(2), issued through
	// controlReadConn so it never waits for readLoop.
	nonblocking *ipv4.PacketConn
}

func newListenerIO(conn *net.UDPConn) listenerIO {
	rc, err := conn.SyscallConn()
	if err != nil {
		// readLoop falls back to ReadFromUDP, and reads don't drain.
		return listenerIO{}
	}
	return listenerIO{
		blocking:    ipv4.NewPacketConn(conn),
		nonblocking: ipv4.NewPacketConn(&controlReadConn{UDPConn: conn, rc: rc}),
	}
}

func (lio listenerIO) canDrain() bool { return lio.nonblocking != nil }

// controlReadConn is the listener as the drains hand it to x/net: its
// RawConn.Read runs the read callback once inside RawConn.Control.
//
// The plain RawConn.Read holds the socket's read lock for the whole read, and
// readLoop holds that lock while it is parked waiting for a datagram. A drain
// reading through it would wait for readLoop's next datagram, and forever if
// none came (say the read's own stamp was lost: its slow-path query is only
// sent after the drain). Control only pins the descriptor, so a drain runs
// alongside readLoop.
//
// The read never blocks: the socket is non-blocking and the flag is
// MSG_DONTWAIT, for which x/net completes the read on its first attempt. Reading
// outside the poller is safe for readLoop: it can leave it a spurious wakeup
// (an empty read, then it parks again), never a missed one, because anything
// still queued when readLoop parks arrived after its last empty read and so
// signals the poller again.
type controlReadConn struct {
	*net.UDPConn
	rc syscall.RawConn
}

func (c *controlReadConn) SyscallConn() (syscall.RawConn, error) {
	return controlReadRawConn{c.rc}, nil
}

type controlReadRawConn struct{ syscall.RawConn }

func (r controlReadRawConn) Read(f func(fd uintptr) bool) error {
	return r.Control(func(fd uintptr) { f(fd) })
}

// listenerBatch is the preallocated receive buffers for one listener read.
type listenerBatch struct{ msgs []ipv4.Message }

func newListenerBatch() *listenerBatch {
	buf := make([]byte, listenerBatchLen*listenerBufLen)
	b := &listenerBatch{msgs: make([]ipv4.Message, listenerBatchLen)}
	for i := range b.msgs {
		lo, hi := i*listenerBufLen, (i+1)*listenerBufLen
		b.msgs[i].Buffers = [][]byte{buf[lo:hi:hi]}
	}
	return b
}

// datagram returns the i-th datagram of the last read into b.
func (b *listenerBatch) datagram(i int) []byte {
	m := &b.msgs[i]
	return m.Buffers[0][:m.N]
}

// readListenerBatch blocks until a datagram is queued on the listener, then
// reads it and whatever else is queued behind it, up to a batch, into b.
func (sc *UdpSidechannel) readListenerBatch(b *listenerBatch) (int, error) {
	if sc.lio.blocking == nil {
		n, _, err := sc.conn.ReadFromUDP(b.msgs[0].Buffers[0])
		if err != nil {
			return 0, err
		}
		b.msgs[0].N = n
		return 1, nil
	}
	n, err := sc.lio.blocking.ReadBatch(b.msgs, 0)
	if err != nil {
		return 0, err
	}
	return n, nil
}

// drainListenerBatch reads whatever is queued on the listener, up to a batch,
// into b without blocking. It returns 0 when nothing is queued (EAGAIN) or the
// listener is closed.
func (sc *UdpSidechannel) drainListenerBatch(b *listenerBatch) int {
	n, err := sc.lio.nonblocking.ReadBatch(b.msgs, syscall.MSG_DONTWAIT)
	if err != nil {
		return 0
	}
	return n
}
