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

package sidechannel

import (
	"context"
	"math"
	"strconv"
	"testing"

	"google.golang.org/grpc/metadata"
)

// TestReadGateMarkerFromIncomingContext: the server's lookup returns what
// ExtractReadGateMarker returns on the copied metadata, for every shape a
// marker header can take.
func TestReadGateMarkerFromIncomingContext(t *testing.T) {
	in := func(md metadata.MD) context.Context {
		return metadata.NewIncomingContext(context.Background(), md)
	}
	for _, tc := range []struct {
		name string
		ctx  context.Context
		want uint64
	}{
		{"no metadata", context.Background(), 0},
		{"no marker", in(metadata.Pairs("other", "1")), 0},
		{"marker", in(metadata.Pairs("other", "1", ReadGateMarkerMetaKey, "47244640257")), 47244640257},
		{"first of several", in(metadata.Pairs(ReadGateMarkerMetaKey, "7", ReadGateMarkerMetaKey, "8")), 7},
		{"not a number", in(metadata.Pairs(ReadGateMarkerMetaKey, "x")), 0},
		{"empty", in(metadata.MD{ReadGateMarkerMetaKey: {}}), 0},
		{"out of range", in(metadata.Pairs(ReadGateMarkerMetaKey, "99999999999999999999")), math.MaxUint64},
		// MD is a plain map, so a hand-built one may not be lower-cased.
		{"mixed-case key", in(metadata.MD{"X-Etcd-Read-Gate-Marker": {"42"}}), 42},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := ReadGateMarkerFromIncomingContext(tc.ctx)
			if got != tc.want {
				t.Fatalf("got %d, want %d", got, tc.want)
			}
			var old uint64
			if md, ok := metadata.FromIncomingContext(tc.ctx); ok {
				old = ExtractReadGateMarker(md)
			}
			if got != old {
				t.Fatalf("got %d, but ExtractReadGateMarker(FromIncomingContext) gives %d", got, old)
			}
		})
	}
}

// TestReadGateMarkerFromIncomingContextCopiesNothing: the lookup must not copy
// the request's other headers, as metadata.FromIncomingContext does. The one
// allocation is gRPC's copy of the marker's value slice.
func TestReadGateMarkerFromIncomingContextCopiesNothing(t *testing.T) {
	md := metadata.Pairs(ReadGateMarkerMetaKey, "47244640257")
	for i := 0; i < 16; i++ {
		md.Append("x-other-"+strconv.Itoa(i), "value")
	}
	ctx := metadata.NewIncomingContext(context.Background(), md)
	if allocs := testing.AllocsPerRun(100, func() {
		if ReadGateMarkerFromIncomingContext(ctx) != 47244640257 {
			t.Fatal("wrong marker")
		}
	}); allocs > 1 {
		t.Fatalf("%v allocations per lookup, want at most 1", allocs)
	}
}
