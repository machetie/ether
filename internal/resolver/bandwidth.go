package resolver

import (
	"slices"
	"sort"

	"github.com/braedonsaunders/ether/internal/core"
)

// Bandwidth fit precedes remembered availability and soft quality preferences.
// Reserve 10% above the file average for variable-rate peaks. Unknown size or
// duration is not a rejection; the probe and transcode decision still apply.
func sourceBandwidthFit(r core.Release, caps core.ClientCaps, title *core.Title) int {
	if caps.MaxBitrateKbps <= 0 || r.Size <= 0 || title == nil || title.Runtime <= 0 {
		return 0
	}
	average := float64(r.Size) * 8 / title.Runtime.Seconds() / 1000
	if average*1.1 <= float64(caps.MaxBitrateKbps) {
		return 1
	}
	return -1
}

func (c candidate) knownVideoCopy() bool {
	return c.videoPenalty == 0 && (c.videoProbed || c.rel.Info.VideoCodec != "")
}

func favorRequestedSource(cands []candidate, caps core.ClientCaps) {
	if caps.MaxBitrateKbps > 0 && !caps.DefaultRemoteBitrate {
		cleanHD := func(c candidate) bool {
			return c.rel.Info.Height >= 720 && !c.identityWeak && !c.identityConflict && !c.audioUnverified && !c.starved && !c.belowScore && c.langOK
		}
		fitsCap := func(c candidate) bool { return cleanHD(c) && c.bandwidth > 0 }
		// A below-floor copy fits only when no copy that meets the floor does.
		if slices.ContainsFunc(cands, func(c candidate) bool { return fitsCap(c) && !c.fallback }) {
			plain := fitsCap
			fitsCap = func(c candidate) bool { return plain(c) && !c.fallback }
		}
		if slices.ContainsFunc(cands, fitsCap) {
			sort.SliceStable(cands, func(i, j int) bool {
				return fitsCap(cands[i]) && !fitsCap(cands[j]) && (cands[j].bandwidth <= 0 || cands[j].fallback)
			})
		} else if caps.MaxBitrateKbps <= 12000 && !slices.ContainsFunc(cands, func(c candidate) bool { return c.bandwidth > 0 }) {
			hd1080 := func(c candidate) bool { return cleanHD(c) && c.rel.Info.Height <= 1080 }
			sort.SliceStable(cands, func(i, j int) bool {
				return hd1080(cands[i]) && !hd1080(cands[j]) && cands[j].rel.Info.Height > 1080
			})
		}
	}
	// A quality change may prefer a known HD source that saves decoding work.
	// This is a soft preference: never promote unknown/SD, ambiguous, starved,
	// wrong-audio or below-score sources, and never discard a healthy fallback.
	if caps.PreferredSourceHeight >= 720 {
		suitable := func(c candidate) bool {
			return c.rel.Info.Height >= 720 && c.rel.Info.Height <= caps.PreferredSourceHeight && !c.identityWeak && !c.identityConflict && !c.audioUnverified && !c.starved && !c.belowScore && c.langOK
		}
		nonFallbackSuitable := slices.ContainsFunc(cands, func(c candidate) bool { return suitable(c) && !c.fallback })
		rank := func(c candidate) int {
			if c.fallback && nonFallbackSuitable {
				return 3
			}
			if !suitable(c) {
				return 2
			}
			if !c.knownVideoCopy() {
				return 1
			}
			return 0
		}
		sort.SliceStable(cands, func(i, j int) bool { return rank(cands[i]) < rank(cands[j]) })
	}
}
