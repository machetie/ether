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
