package ebml

import "math"

const (
	idEBML    = 0x1a45dfa3
	idSegment = 0x18538067
	idVoid    = 0xec
)

// SegmentEnd returns the file offset at which a Matroska file's Segment ends
// according to its own header, given the first bytes of the file. ok is false
// when head is not Matroska, does not reach the Segment header, or declares an
// unknown size (live recordings).
func SegmentEnd(head []byte) (end int64, ok bool) {
	pos := 0
	for first := true; pos < len(head); first = false {
		id, idLen := Vint(head[pos:], true)
		if idLen == 0 || idLen > 4 || first != (id == idEBML) {
			return 0, false
		}
		size, sizeLen := Vint(head[pos+idLen:], false)
		if sizeLen == 0 || Unknown(size, sizeLen) {
			return 0, false
		}
		pos += idLen + sizeLen
		if id == idSegment {
			if size > math.MaxInt64-uint64(pos) {
				return 0, false
			}
			return int64(pos) + int64(size), true
		}
		if id != idEBML && id != idVoid || size > uint64(len(head)-pos) {
			return 0, false
		}
		pos += int(size)
	}
	return 0, false
}
