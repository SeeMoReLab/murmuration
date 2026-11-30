package crypto

import (
	"bytes"
	"encoding/binary"
	"testing"
)

// makePayloadReference is the original MakePayload, grown by append.
func makePayloadReference(fields ...[]byte) []byte {
	var buf []byte
	var lb [4]byte
	for _, f := range fields {
		binary.BigEndian.PutUint32(lb[:], uint32(len(f)))
		buf = append(buf, lb[:]...)
		buf = append(buf, f...)
	}
	return buf
}

// TestMakePayloadMatchesReference pins the presized MakePayload to the original bytes.
func TestMakePayloadMatchesReference(t *testing.T) {
	cases := [][][]byte{
		{},
		{nil},
		{{}, nil, {1}},
		{[]byte("ACCEPT/verification"), Int32Bytes(3), Int64Bytes(42), bytes.Repeat([]byte{0xab}, 5000)},
	}
	for i, fields := range cases {
		if got, want := MakePayload(fields...), makePayloadReference(fields...); !bytes.Equal(got, want) {
			t.Errorf("case %d: MakePayload = %x, want %x", i, got, want)
		}
	}
}
