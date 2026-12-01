package node

import (
	"bytes"
	"math"
	"testing"

	"murmuration/internal/crypto"
	"murmuration/internal/pb"
)

// gsBytesReference is the original gsBytes, built field by field with MakePayload.
func gsBytesReference(gss []*pb.NodeCheckpoint) []byte {
	nodes := make([][]byte, 0, len(gss))
	for _, gs := range gss {
		fields := make([][]byte, 0, 3+2*len(gs.Sq))
		fields = append(fields,
			crypto.Int32Bytes(gs.NodeId),
			crypto.Int64Bytes(int64(gs.Cp)),
			crypto.Float64Bytes(gs.Pr),
		)
		for _, sq := range gs.Sq {
			fields = append(fields, []byte(sq.Family), crypto.Float64Bytes(sq.Sq))
		}
		nodes = append(nodes, crypto.MakePayload(fields...))
	}
	return crypto.MakePayload(nodes...)
}

// TestGSBytesMatchesReference pins the single-buffer gsBytes to the original encoding.
func TestGSBytesMatchesReference(t *testing.T) {
	cases := map[string][]*pb.NodeCheckpoint{
		"empty":   nil,
		"no sq":   {{NodeId: 3, Cp: 7, Pr: 1}},
		"genesis": {{NodeId: 0, Pr: 1, Sq: []*pb.FamilySQ{{Family: "verification", Sq: 1}, {Family: "selection", Sq: 1}, {Family: "ranking", Sq: 1}}}},
		"varied": {
			{NodeId: 0, Cp: 100, Pr: 0.1, Sq: []*pb.FamilySQ{{Family: "verification", Sq: 2}, {Family: "", Sq: -0.5}}},
			{NodeId: -1, Cp: math.MaxInt32, Pr: math.Inf(1), Sq: []*pb.FamilySQ{{Family: "ranking", Sq: math.NaN()}}},
			{NodeId: 12, Cp: 1 << 40, Pr: 1.9999999},
		},
	}
	for name, gss := range cases {
		if got, want := gsBytes(gss), gsBytesReference(gss); !bytes.Equal(got, want) {
			t.Errorf("%s: gsBytes = %x, want %x", name, got, want)
		}
	}
}
