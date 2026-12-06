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
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/etcd/client/pkg/v3/types"
)

// One write per switch per append (2026-12-03): the copies of one append to
// the followers behind a switch all carry the same (term, high-water mark) and
// the switch keeps one register, so only the first copy writes; its reply
// credits every lease holder behind the switch (credit-all).

func writesBySwitch(t *testing.T, msgs []udpSidechannelMsg) map[uint16][]uint64 {
	t.Helper()
	out := map[uint16][]uint64{}
	for _, m := range msgs {
		w := decodeSidechannelMsg(m.msg[:])
		out[w.magic] = append(out[w.magic], w.to)
	}
	return out
}

// TestTapWritesOncePerSwitch: an append copied to three followers behind one
// switch and one behind another writes once to each switch, on the path of the
// first copy to reach it. A lagging copy writes nothing; the next append writes
// once per switch again, on whichever path copies it first.
func TestTapWritesOncePerSwitch(t *testing.T) {
	sc := newRefreshTestSidechannel(t)
	for _, id := range []uint64{2, 3, 4} {
		addRefreshTestPeer(sc, id)
	}
	other := addRefreshTestPeer(sc, 5)
	other.magic, other.sw = 0xBEEF, sc.switchFor(0xBEEF)
	atomic.StoreUint32(&other.sw.bootID, testBootID)

	for _, id := range []uint64{2, 3, 4, 5} {
		tapMsgApp(sc, id, 5, 899, 1)
	}
	got := writesBySwitch(t, drain(sc))
	if len(got[sc.magic]) != 1 || got[sc.magic][0] != 2 || len(got[0xBEEF]) != 1 || got[0xBEEF][0] != 5 {
		t.Fatalf("writes by switch %v, want one on 2's path and one on 5's", got)
	}

	tapMsgApp(sc, 3, 5, 499, 1) // a catch-up copy below the high-water mark
	if msgs := drain(sc); len(msgs) != 0 {
		t.Fatalf("a lagging copy sent %d writes", len(msgs))
	}

	for _, id := range []uint64{4, 2, 3, 5} {
		tapMsgApp(sc, id, 5, 900, 1)
	}
	got = writesBySwitch(t, drain(sc))
	if len(got[sc.magic]) != 1 || got[sc.magic][0] != 4 || len(got[0xBEEF]) != 1 {
		t.Fatalf("next append's writes by switch %v, want one on 4's path and one on 5's", got)
	}
}

// TestOneReplyCreditsEveryHolderOnce runs one append through the switch
// contract with two lease holders behind the switch: one write, one reply, and
// one credit per holder (before the dedupe: two writes, two replies, and each
// reply credited both holders, four credits).
func TestOneReplyCreditsEveryHolderOnce(t *testing.T) {
	sw := newFakeSwitch(t)
	leader, lr := newSafe1Leader(t, sw)
	tapMsgApp(leader, 2, 5, 99, 1) // learns the boot ID: NACK, re-seed, credit
	lr.next(t)
	// The adoption cleared the switch's dedupe and the re-seed, a
	// retransmission, does not record, so this copy of the same mark writes
	// once more (once per adopted boot).
	tapMsgApp(leader, 3, 5, 99, 1)
	lr.next(t)
	lr.none(t, 50*time.Millisecond)

	leader.SetLeaseHolders([]uint64{2, 3})
	tapMsgApp(leader, 3, 5, 100, 1)
	tapMsgApp(leader, 2, 5, 100, 1)
	got := map[uint64]uint64{}
	for i := 0; i < 2; i++ {
		c := lr.next(t)
		got[c.m.From] = c.m.Index
	}
	lr.none(t, 50*time.Millisecond)
	if len(got) != 2 || got[2] != 101 || got[3] != 101 {
		t.Fatalf("credits %v, want 101 once to each of 2 and 3", got)
	}
	if st := sw.stamp(); st.index != 101 || st.term != 5 {
		t.Fatalf("stamp %+v, want 101 at term 5", st)
	}
}

// TestReplyMarksSwitchAnsweredForAllPaths: a reply on one path shows that the
// switch's register holds this boot's state, so the idle refresh skips every
// holder behind that switch, and still refreshes a holder behind a switch that
// has not answered. The next tick, with no reply in between, refreshes all.
func TestReplyMarksSwitchAnsweredForAllPaths(t *testing.T) {
	sc := newRefreshTestSidechannel(t)
	a := addRefreshTestPeer(sc, 2)
	addRefreshTestPeer(sc, 3)
	other := addRefreshTestPeer(sc, 4)
	other.magic, other.sw = 0xBEEF, sc.switchFor(0xBEEF)
	atomic.StoreUint32(&other.sw.bootID, testBootID)
	sc.highWater, sc.leaderTerm = 500, uint64(testTerm)
	holders := []uint64{2, 3, 4}

	sc.handleUdpSidechannelMsg(encodeAskAckIndexResp(sc, 2, 500), a)
	sc.RefreshIdleSwitches(holders)
	msgs := drain(sc)
	if len(msgs) != 1 || msgs[0].peerID != types.ID(4) {
		var ids []types.ID
		for _, m := range msgs {
			ids = append(ids, m.peerID)
		}
		t.Fatalf("refreshed %v, want only 4 (behind the switch that did not answer)", ids)
	}

	sc.RefreshIdleSwitches(holders)
	if msgs := drain(sc); len(msgs) != 3 {
		t.Fatalf("second tick refreshed %d paths, want all 3", len(msgs))
	}
}
