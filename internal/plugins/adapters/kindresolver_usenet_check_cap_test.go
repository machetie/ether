package adapters

import (
	"context"
	"testing"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
)

func newCheckCapResolver(gate chan struct{}) (*KindResolver, *stubUsenetEngine, core.SourceQuery) {
	nzb := sampleTestNZB("cap-album")
	idx := &stubUsenetIndexer{nzbs: map[string][]byte{"https://idx.test/cap.nzb": nzb}}
	if gate != nil {
		idx.fetchFn = func(ctx context.Context, _ core.Release) ([]byte, error) {
			select {
			case <-gate:
				return nzb, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	eng := &stubUsenetEngine{checkRes: core.UsenetCheckResult{Available: true, Checked: 5}}
	kr := NewKindResolver(KindResolverDeps{Indexer: idx, Engine: eng})
	q := core.SourceQuery{
		Kind:      "usenet_check",
		Candidate: &core.SourceCandidate{NZBURL: "https://idx.test/cap.nzb", Indexer: "idx"},
	}
	return kr, eng, q
}

func TestUsenetCheckTimeoutReturnsStartedAndJoins(t *testing.T) {
	gate := make(chan struct{})
	kr, eng, q := newCheckCapResolver(gate)
	t.Cleanup(kr.closeSourceFlights)
	ctx := context.Background()

	capped := q
	capped.TimeoutMS = 50
	start := time.Now()
	res, err := kr.ResolveSourcesWithResult(ctx, "plug", capped)
	took := time.Since(start)
	if err != nil || !res.Started || len(res.Candidates) != 0 {
		t.Fatalf("capped check = %+v err=%v, want started with no candidates", res, err)
	}
	if took < releaseFilesWaitFloor || took > 2*time.Second {
		t.Fatalf("capped check took %v, want about the %v floor", took, releaseFilesWaitFloor)
	}
	// A second capped call joins the same flight and expires again.
	if res, err = kr.ResolveSourcesWithResult(ctx, "plug", capped); err != nil || !res.Started {
		t.Fatalf("second capped check = %+v err=%v, want started", res, err)
	}

	// An uncapped call joins the running check and gets its verdict.
	done := make(chan core.SourceResolveResult, 1)
	go func() {
		r, _ := kr.ResolveSourcesWithResult(ctx, "plug", q)
		done <- r
	}()
	close(gate)
	select {
	case r := <-done:
		if r.Started || len(r.Candidates) != 1 || r.Candidates[0].UsenetCheck == nil || !r.Candidates[0].UsenetCheck.Available {
			t.Fatalf("joined call = %+v, want the verdict", r)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("joined call did not finish")
	}
	// The verdict is cached: a later call answers from it without a new check.
	res, err = kr.ResolveSourcesWithResult(ctx, "plug", capped)
	if err != nil || res.Started || len(res.Candidates) != 1 || res.Candidates[0].UsenetCheck == nil {
		t.Fatalf("cached call = %+v err=%v, want the verdict", res, err)
	}
	if got := eng.checks(); got != 1 {
		t.Fatalf("CheckArticles ran %d times, want 1", got)
	}
}

func TestUsenetCheckTimeoutFinishingInTimeReturnsVerdict(t *testing.T) {
	kr, _, q := newCheckCapResolver(nil)
	t.Cleanup(kr.closeSourceFlights)
	q.TimeoutMS = 5000
	res, err := kr.ResolveSourcesWithResult(context.Background(), "plug", q)
	if err != nil || res.Started || len(res.Candidates) != 1 || res.Candidates[0].UsenetCheck == nil {
		t.Fatalf("check within the cap = %+v err=%v, want the verdict", res, err)
	}
}

func TestUsenetCheckWaitsWithoutTimeoutMS(t *testing.T) {
	gate := make(chan struct{})
	kr, _, q := newCheckCapResolver(gate)
	t.Cleanup(kr.closeSourceFlights)
	const delay = 400 * time.Millisecond
	time.AfterFunc(delay, func() { close(gate) })
	start := time.Now()
	res, err := kr.ResolveSourcesWithResult(context.Background(), "plug", q)
	if err != nil || res.Started || len(res.Candidates) != 1 || res.Candidates[0].UsenetCheck == nil {
		t.Fatalf("uncapped check = %+v err=%v", res, err)
	}
	if time.Since(start) < delay {
		t.Fatalf("uncapped check returned before the check finished")
	}
}
