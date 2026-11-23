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

//go:build !linux

package rafthttp

import "net"

// listenerIO: without recvmmsg(2), readLoop reads one datagram per call, as it
// always has, and reads don't drain the listener (see the Linux version).
type listenerIO struct{}

func newListenerIO(*net.UDPConn) listenerIO { return listenerIO{} }

func (listenerIO) canDrain() bool { return false }

// listenerBatch holds one datagram.
type listenerBatch struct {
	buf [9000]byte
	n   int
}

func newListenerBatch() *listenerBatch { return &listenerBatch{} }

// datagram returns the datagram of the last read into b.
func (b *listenerBatch) datagram(int) []byte { return b.buf[:b.n] }

// readListenerBatch blocks until a datagram arrives and reads it into b.
func (sc *UdpSidechannel) readListenerBatch(b *listenerBatch) (int, error) {
	n, _, err := sc.conn.ReadFromUDP(b.buf[:])
	if err != nil {
		return 0, err
	}
	b.n = n
	return 1, nil
}

func (sc *UdpSidechannel) drainListenerBatch(*listenerBatch) int { return 0 }
