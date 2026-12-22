package stream

import (
	"context"
	"fmt"

	"github.com/braedonsaunders/ether/internal/container/ebml"
	"github.com/braedonsaunders/ether/internal/debuggate"
	"github.com/braedonsaunders/ether/internal/logredact"
)

// videoHeadBytes covers a Matroska file's EBML header and Segment header, and
// stays within the video's first article, which every play needs anyway.
const videoHeadBytes = 256

// planComplete plans c and rejects a video that was cut off before it was
// posted.
func (b *builder) planComplete(ctx context.Context, c candidate) (*plan, error) {
	p, err := b.planFor(ctx, c)
	if err != nil {
		return nil, err
	}
	if err := b.checkVideoLength(ctx, p, false); err != nil {
		return nil, err
	}
	return p, nil
}

// checkVideoLength returns ErrTruncatedVideo when a Matroska file lacks 1% or
// more of the bytes its Segment header declares. Such a file starts normally,
// but has no seek index and ends early, and its articles, archive sizes and
// PAR2 index all agree with each other. A smaller loss is only logged. A video
// that cannot be judged passes, and so does one whose head cannot be read.
// trustSizes accepts posted file sizes that no article confirmed yet: a saved
// layout knows them, and failing it only plans the release again.
func (b *builder) checkVideoLength(ctx context.Context, p *plan, trustSizes bool) error {
	if _, nonVideo := b.rel.doc.NonVideoHint(); nonVideo || p.rawNonVideo ||
		p.kind == kindArchiveRaw || p.disc != nil || p.encrypted != nil {
		return nil
	}
	started := debuggate.Start(ctx, b.e.log)
	buf := make([]byte, min(p.size, videoHeadBytes))
	fo := b.fo
	fo.noRepair = true // an optional read must not wait for PAR2 recovery
	n, err := readPlan(ctx, b.e, b.rel, p, buf, 0, b.prio, fo)
	if err != nil && n < len(buf) {
		return nil
	}
	end, ok := ebml.SegmentEnd(buf[:n])
	if !ok || end <= p.size {
		b.logBuildPhase("video length", started, nil)
		return nil
	}
	if !trustSizes && (p.kind == kindPlain || p.kind == kindSplit) {
		// Archives state the video's size; posted files must have shown theirs.
		for _, pf := range p.vols {
			if !pf.SizeKnown() {
				return nil
			}
		}
	}
	rejected := (end-p.size)*100 >= end
	b.e.log.InfoContext(ctx, "stream: video is shorter than its header says",
		"release_ref", logredact.Fingerprint(b.fo.cacheID), "kind", p.kind, "size", p.size,
		"declared", end, "percent", 100*float64(p.size)/float64(end), "rejected", rejected)
	if !rejected {
		return nil
	}
	err = fmt.Errorf("%w: %d of %d bytes", ErrTruncatedVideo, p.size, end)
	b.logBuildPhase("video length", started, err)
	return err
}
