package resolver

import (
	"testing"

	"github.com/braedonsaunders/ether/internal/core"
)

func fallbackTestCand(id string, height int, fallback bool, track int) candidate {
	return candidate{
		rel:             core.Release{ID: id, Info: core.ReleaseInfo{Height: height}},
		fallback:        fallback,
		trackPreference: track,
		langOK:          true,
	}
}

// A below-floor copy must not outrank a copy that meets the floor just because
// its audio evidence is stronger.
func TestPrioritizeOwnerTracksKeepsFallbackLast(t *testing.T) {
	cands := []candidate{
		fallbackTestCand("p720", 720, true, 4),
		fallbackTestCand("a1080", 1080, false, 2),
		fallbackTestCand("b1080", 1080, false, 0),
	}
	prioritizeOwnerTracks(cands)
	if cands[0].rel.ID != "a1080" || cands[1].rel.ID != "b1080" || cands[2].rel.ID != "p720" {
		t.Fatalf("order = %s %s %s, want a1080 b1080 p720", cands[0].rel.ID, cands[1].rel.ID, cands[2].rel.ID)
	}
}

func TestPrioritizeOwnerTracksFallbackWinsWhenAlone(t *testing.T) {
	cands := []candidate{
		fallbackTestCand("p480", 480, true, 0),
		fallbackTestCand("p720", 720, true, 4),
	}
	prioritizeOwnerTracks(cands)
	if cands[0].rel.ID != "p720" {
		t.Fatalf("lead = %s, want p720", cands[0].rel.ID)
	}
}

// A remote client with a real bitrate cap or a preferred height that a
// non-fallback copy meets must not lead with a below-floor copy.
func TestFavorRequestedSourceKeepsFallbackBehindFittingCopy(t *testing.T) {
	mk := func() []candidate {
		p := fallbackTestCand("p720", 720, true, 0)
		p.bandwidth = 1
		a := fallbackTestCand("a1080", 1080, false, 0)
		a.bandwidth = 1
		return []candidate{p, a}
	}
	for name, caps := range map[string]core.ClientCaps{
		"bitrate": {MaxBitrateKbps: 20000},
		"height":  {PreferredSourceHeight: 1080},
	} {
		cands := mk()
		favorRequestedSource(cands, caps)
		prioritizeOwnerTracks(cands)
		if cands[0].rel.ID != "a1080" {
			t.Errorf("%s: lead = %s, want a1080", name, cands[0].rel.ID)
		}
	}
}

// An explicit 720p request that no non-fallback copy fits keeps the 720p copy.
func TestFavorRequestedSourceFallbackWinsWhenNothingElseFits(t *testing.T) {
	a := fallbackTestCand("a1080", 1080, false, 0)
	p := fallbackTestCand("p720", 720, true, 0)
	p.bandwidth = 1
	a.bandwidth = -1
	cands := []candidate{a, p}
	favorRequestedSource(cands, core.ClientCaps{MaxBitrateKbps: 4000})
	if cands[0].rel.ID != "p720" {
		t.Fatalf("lead = %s, want p720", cands[0].rel.ID)
	}
	cands = []candidate{a, p}
	favorRequestedSource(cands, core.ClientCaps{PreferredSourceHeight: 720})
	if cands[0].rel.ID != "p720" {
		t.Fatalf("height: lead = %s, want p720", cands[0].rel.ID)
	}
}
