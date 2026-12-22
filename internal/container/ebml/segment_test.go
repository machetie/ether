package ebml

import (
	"bytes"
	"testing"
)

func TestSegmentEnd(t *testing.T) {
	header := append([]byte{0x1a, 0x45, 0xdf, 0xa3, 0xa3}, make([]byte, 35)...)
	segment := []byte{0x18, 0x53, 0x80, 0x67, 0x01, 0x00, 0x00, 0x01, 0x26, 0x38, 0x6f, 0xfb}
	join := func(parts ...[]byte) []byte { return bytes.Join(parts, nil) }
	for _, tc := range []struct {
		name string
		head []byte
		end  int64
		ok   bool
	}{
		// Values from a real 4936200239-byte file.
		{"known size", join(header, segment, []byte{0x11, 0x4d}), 4936200239, true},
		{"void before segment", join(header, []byte{0xec, 0x82, 0, 0}, segment), 4936200243, true},
		{"unknown size", join(header, segment[:4], []byte{0x01, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}), 0, false},
		{"one-byte unknown size", join(header, segment[:4], []byte{0xff}), 0, false},
		{"largest size", join(header, segment[:4], []byte{0x01, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfe}), 52 + 1<<56 - 2, true},
		{"head ends in the segment size", join(header, segment[:9]), 0, false},
		{"head ends in the EBML header", header[:20], 0, false},
		{"other element before segment", join(header, []byte{0xbf, 0x80}, segment), 0, false},
		{"second EBML header", join(header, header, segment), 0, false},
		{"segment without EBML header", segment, 0, false},
		{"not matroska", []byte("RIFF\x00\x00\x00\x00AVI "), 0, false},
		{"empty", nil, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if end, ok := SegmentEnd(tc.head); end != tc.end || ok != tc.ok {
				t.Fatalf("SegmentEnd = %d, %v; want %d, %v", end, ok, tc.end, tc.ok)
			}
		})
	}
}
