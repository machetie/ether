package adapters_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/stream"
)

// nzbReleaseEngine opens an NZB payload that names the failure to simulate.
type nzbReleaseEngine struct {
	core.Engine
}

func (nzbReleaseEngine) Open(ctx context.Context, id string, data []byte) (core.MediaSource, error) {
	switch {
	case strings.Contains(string(data), "INCOMPLETE"):
		return nil, fmt.Errorf("%w: %w: 01 - Track.flac lacks 1 of 358 parts", core.ErrReleaseRejected, stream.ErrIncomplete)
	case strings.Contains(string(data), "TIMEOUT"):
		return nil, fmt.Errorf("open release: %w", context.DeadlineExceeded)
	}
	return kindFailoverEngine{}.Open(ctx, id, data)
}

func nzbReleaseSource(id string) core.PlayableSource {
	return core.PlayableSource{
		ID: id, Pattern: "release", MIME: "audio/flac",
		Release: &core.ReleaseHint{NZBURL: "https://media.example/" + id + ".nzb"},
	}
}

func newNZBRig(t *testing.T, payloadA string) *goneRig {
	return newGoneRig(t, func(g *goneRig) {
		g.mkSource = nzbReleaseSource
		g.engine = nzbReleaseEngine{}
		g.indexer = &kindFailoverIndexer{nzbPayloads: map[string][]byte{
			"https://media.example/A.nzb": []byte(payloadA),
			"https://media.example/B.nzb": []byte("GOOD"),
		}}
	})
}

// A release the NZB shows incomplete is refused: remembered, sent as exclude
// and host_refused, and the plugin is re-asked in the same press.
func TestIncompleteReleaseIsRefusedAndReasked(t *testing.T) {
	g := newNZBRig(t, "INCOMPLETE")
	g.answer = answerUnlessExcluded
	if got := g.press(t); !strings.HasPrefix(got, "GOOD") {
		t.Fatalf("served %q, want B's payload", got)
	}
	if n := g.resolveCalls(); n != 2 {
		t.Fatalf("resolve calls = %d, want 2", n)
	}
	if !slices.Contains(g.excludes[1], "A") || !slices.Contains(g.hostRefused[1], "A") {
		t.Fatalf("re-ask exclude %v host_refused %v, want A in both", g.excludes[1], g.hostRefused[1])
	}
}

// A timeout is transient: nothing is remembered and nothing is re-asked.
func TestTimedOutReleaseIsNotRefused(t *testing.T) {
	g := newNZBRig(t, "TIMEOUT")
	g.answer = func([]string) []string { return []string{"A"} }
	if m, err := g.kr.OpenKindExcluding(context.Background(), g.viewer, g.item.Key, nil, nil); err == nil {
		m.Closer.Close()
		t.Fatal("open succeeded, want failure")
	}
	if n := g.resolveCalls(); n != 1 {
		t.Fatalf("resolve calls = %d, want 1 (no re-ask)", n)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.excludes[0]) != 0 || len(g.hostRefused[0]) != 0 {
		t.Fatalf("resolve exclude %v host_refused %v, want none", g.excludes[0], g.hostRefused[0])
	}
}
