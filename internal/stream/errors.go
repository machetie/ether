package stream

import (
	"errors"
	"fmt"

	"github.com/braedonsaunders/ether/internal/archive"
	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/nzb"
)

type noPlayableFileError struct{}

func (noPlayableFileError) Error() string { return "stream: no playable file in release" }
func (noPlayableFileError) Unwrap() error { return core.ErrNoUsableFile }

// Typed errors returned by Open, Prefetch and Check. They are re-exported
// from the packages that detect them so callers (the resolver, playback)
// only need to import stream. Errors are wrapped with context; use
// errors.Is.
var (
	// ErrNoPlayableFile: the release has no playable file the engine can serve
	// (only samples/extras, unsupported containers, or nothing recognisable).
	// Unwraps to core.ErrNoUsableFile.
	ErrNoPlayableFile error = noPlayableFileError{}
	// ErrCompressed: the video sits in a compressed (non-store) archive.
	ErrCompressed = archive.ErrCompressed
	// ErrEncrypted: the archive is password protected (headers or data).
	ErrEncrypted = archive.ErrEncrypted
	// ErrSolid: the archive is solid, so a file cannot be read in isolation.
	ErrSolid = archive.ErrSolid
	// ErrUnsupported: an archive feature the engine cannot stream.
	ErrUnsupported = archive.ErrUnsupported
	// ErrCorrupt: archive headers or the segment layout are inconsistent.
	ErrCorrupt = archive.ErrCorrupt
	// ErrInvalidNZB: the NZB could not be parsed.
	ErrInvalidNZB = nzb.ErrInvalid
	// ErrIncomplete: the NZB itself lacks segments or volumes of the main
	// file. Use errors.Is to check accompanying classification such as
	// core.ErrReleaseRejected or core.ErrArticleMissing.
	ErrIncomplete = errors.New("stream: release is incomplete")
	// ErrPar2Mismatch: the content does not match the checksums in the
	// release's own PAR2 index (a wrong or damaged upload that yEnc CRCs
	// cannot catch). It wraps ErrCorrupt, so it is a rejection.
	ErrPar2Mismatch = fmt.Errorf("stream: content does not match the release's par2 checksums: %w", archive.ErrCorrupt)
	// ErrTruncatedVideo: the video was cut off before it was posted, so its own
	// header declares more bytes than it has. It wraps ErrCorrupt, so it is a
	// rejection.
	ErrTruncatedVideo = fmt.Errorf("stream: video is shorter than its header says: %w", archive.ErrCorrupt)
	// ErrClosed is returned by ReadAt after Close.
	ErrClosed = errors.New("stream: source closed")
)

// IsRejection reports whether err means the release itself can never be
// streamed (as opposed to a transient network or context error), so a
// resolver should move on and may mark the release bad.
func IsRejection(err error) bool {
	for _, target := range []error{ErrNoPlayableFile, ErrCompressed, ErrEncrypted, ErrSolid, ErrUnsupported, ErrCorrupt, ErrInvalidNZB, ErrIncomplete, archive.ErrMissingVolume} {
		if errors.Is(err, target) {
			return true
		}
	}
	return isMissing(err)
}
