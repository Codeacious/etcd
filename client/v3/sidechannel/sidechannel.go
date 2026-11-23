// Package sidechannel holds the wire format and gRPC-metadata helpers for the
// P4 switch UDP read-gate protocol. It is intentionally small and dependency-
// light so client-side code (including out-of-tree experiment drivers) can
// import it without pulling server-side packages.
//
// The 35-byte wire format has exactly one other independent encoding: the P4
// program (tack/tack-switch-agen.p4). Layout changes must land in both. The
// rafthttp listener/balancer and the gcp client-worker consume this package
// rather than re-implementing the layout.
package sidechannel

import (
	"context"
	"encoding/binary"
	"math/rand/v2"
	"strconv"

	"google.golang.org/grpc/metadata"
)

const (
	// ReadGateMarkerMetaKey is the gRPC metadata key carrying the per-request
	// read-gate marker for P4 switch-gated linearizable reads.
	ReadGateMarkerMetaKey = "x-etcd-read-gate-marker"

	// MsgTypeReadIndex is the raw byte the P4 program matches at offset 2 of
	// the sidechannel payload to identify a read-gate request. It must equal
	// raftpb.MessageType_MsgReadIndex; hard-coded here so this package stays
	// free of a go.etcd.io/raft/v3 dependency.
	MsgTypeReadIndex byte = 15

	// DefaultMagic is the canonical 2-byte wire magic at offset [0:2] of every
	// read-gate payload. The etcd UDP listener, the client drivers, and the P4
	// program must all agree on it; keep the three in sync.
	DefaultMagic uint16 = 0xFEED

	// DefaultPort is the canonical UDP port the switch listens on for read-gate
	// packets. Same cross-component sync requirement as DefaultMagic.
	DefaultPort = 7700
)

// MsgLen is the fixed length of every sidechannel payload.
const MsgLen = 43

// EncodeReadGateMsg packs a read-gate UDP payload.
//
// Layout (big-endian):
//
//	[0:2]   magic
//	[2]     message type (MsgTypeReadIndex)
//	[3:11]  to   (peer ID)
//	[11:19] from (peer ID)
//	[19:27] marker
//	[27:35] value   (0 — the switch overwrites it in flight with its saved index)
//	[35:39] boot ID (0 — the switch overwrites it with its own)
//	[39:43] term    (0 — the switch overwrites it with the term of the leader
//	                 whose write it last accepted; the server uses the value
//	                 only in that term)
func EncodeReadGateMsg(magic uint16, fromID, toID, marker uint64) [MsgLen]byte {
	var msg [MsgLen]byte
	binary.BigEndian.PutUint16(msg[0:2], magic)
	msg[2] = MsgTypeReadIndex
	binary.BigEndian.PutUint64(msg[3:11], toID)
	binary.BigEndian.PutUint64(msg[11:19], fromID)
	binary.BigEndian.PutUint64(msg[19:27], marker)
	return msg
}

// NewMarkerSeed returns a mask for the upper 32 bits needed for client read-gate markers.
// The seed randomizes the upper 32 bits but forces them nonzero.
// Upper zero markers are reserved for leader-minted markers during fallback switch queries.
func NewMarkerSeed() uint64 {
	upper := rand.Uint32()
	if upper == 0 {
		upper = 1
	}
	return uint64(upper)<<32 | 1
}

// AttachReadGateMarker attaches the read-gate marker to the outgoing gRPC
// context metadata. Call for any outgoing linearizable read that the switch
// should gate.
func AttachReadGateMarker(ctx context.Context, marker uint64) context.Context {
	return metadata.AppendToOutgoingContext(ctx,
		ReadGateMarkerMetaKey, strconv.FormatUint(marker, 10))
}

// ExtractReadGateMarker parses the read-gate marker from gRPC metadata.
// Use metadata.FromIncomingContext on the server, metadata.FromOutgoingContext
// on the client before calling. Returns 0 if no marker is present.
// On a server's read path, ReadGateMarkerFromIncomingContext is cheaper.
func ExtractReadGateMarker(md metadata.MD) uint64 {
	return parseReadGateMarker(md.Get(ReadGateMarkerMetaKey))
}

// ReadGateMarkerFromIncomingContext returns the read-gate marker in a server's
// incoming gRPC metadata, or 0 if there is none. It looks up only
// ReadGateMarkerMetaKey (metadata.FromIncomingContext copies every header) and
// parses it as ExtractReadGateMarker does.
func ReadGateMarkerFromIncomingContext(ctx context.Context) uint64 {
	return parseReadGateMarker(metadata.ValueFromIncomingContext(ctx, ReadGateMarkerMetaKey))
}

// parseReadGateMarker parses the first marker value: 0 if there is none or it
// is not a number, and math.MaxUint64 if it is out of range (strconv.ParseUint).
func parseReadGateMarker(vals []string) uint64 {
	if len(vals) == 0 {
		return 0
	}
	v, _ := strconv.ParseUint(vals[0], 10, 64)
	return v
}
