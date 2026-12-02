package adapters

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/plugins"
)

// delayedListEngine lists a release after a delay, so a test can tell a
// listing that was waited for from one that runs on its own.
type delayedListEngine struct {
	stubEngine
	delay time.Duration
	calls *atomic.Int32
	gate  chan struct{} // when set, listings also wait for it to close
}

func (e delayedListEngine) ListFiles(ctx context.Context, _ string, _ []byte) ([]core.ReleaseFile, error) {
	e.calls.Add(1)
	if e.gate != nil {
		select {
		case <-e.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	select {
	case <-time.After(e.delay):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return []core.ReleaseFile{{Index: 0, Path: "Album.flac", Size: 10}}, nil
}

// nzbMapIndexer serves fixed NZB documents; safe for concurrent listings.
type nzbMapIndexer struct {
	releaseFilesIndexer
}

func (i *nzbMapIndexer) FetchNZB(_ context.Context, rel core.Release) ([]byte, error) {
	if b, ok := i.nzbs[rel.NZBURL]; ok {
		return b, nil
	}
	return nil, core.ErrNotAvailable
}

func newDetachTestResolver(t *testing.T, n int, eng delayedListEngine) (*KindResolver, []core.SourceQuery) {
	t.Helper()
	nzbs := map[string][]byte{}
	queries := make([]core.SourceQuery, 0, n)
	for i := 0; i < n; i++ {
		url := fmt.Sprintf("https://idx.test/nzb/%d", i)
		nzbs[url] = []byte(`<nzb><file poster="p" date="1" subject="&quot;Album.flac&quot; yEnc (1/1)"><groups><group>a.b</group></groups>` +
			`<segments><segment bytes="1031" number="1">a@x</segment></segments></file></nzb>`)
		queries = append(queries, core.SourceQuery{
			Kind:      "release_files",
			Candidate: &core.SourceCandidate{NZBURL: url, Indexer: "idx"},
		})
	}
	kr := NewKindResolver(KindResolverDeps{
		Indexer: &nzbMapIndexer{releaseFilesIndexer{nzbs: nzbs}},
		Engine:  eng,
	})
	t.Cleanup(kr.closeSourceFlights)
	return kr, queries
}

func TestReleaseFilesDetachRunsListingsTogether(t *testing.T) {
	const delay = 400 * time.Millisecond
	calls := &atomic.Int32{}
	kr, qs := newDetachTestResolver(t, 3, delayedListEngine{delay: delay, calls: calls})
	ctx := context.Background()

	start := time.Now()
	for i := range qs {
		q := qs[i]
		q.Detach = true
		res, err := kr.ResolveSourcesWithResult(ctx, "plug", q)
		if err != nil {
			t.Fatalf("detached listing %d: %v", i, err)
		}
		if !res.Started || len(res.Candidates) != 0 {
			t.Fatalf("detached listing %d = %+v, want started with no candidates", i, res)
		}
	}
	if took := time.Since(start); took > delay/2 {
		t.Fatalf("starting 3 detached listings took %v, want well under %v", took, delay)
	}

	// The plain calls join the running listings: all three finish in about
	// the time of one.
	var wg sync.WaitGroup
	errs := make([]error, len(qs))
	files := make([]int, len(qs))
	for i := range qs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := kr.ResolveSourcesWithResult(ctx, "plug", qs[i])
			errs[i] = err
			if err == nil && !res.Started && len(res.Candidates) == 1 {
				files[i] = len(res.Candidates[0].Files)
			}
		}()
	}
	wg.Wait()
	total := time.Since(start)
	for i := range qs {
		if errs[i] != nil || files[i] != 1 {
			t.Fatalf("joined call %d: files=%d err=%v", i, files[i], errs[i])
		}
	}
	if total >= 2*delay {
		t.Fatalf("three detached listings took %v, want about one listing (%v)", total, delay)
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("engine listed %d times, want 3 (the joins must not list again)", got)
	}

	// A detached call after the listing is cached answers with the files.
	q := qs[0]
	q.Detach = true
	res, err := kr.ResolveSourcesWithResult(ctx, "plug", q)
	if err != nil || res.Started || len(res.Candidates) != 1 || len(res.Candidates[0].Files) != 1 {
		t.Fatalf("detach on a cached listing = %+v err=%v, want the files", res, err)
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("engine listed %d times after the cached detach, want 3", got)
	}
}

func TestReleaseFilesDetachIsLimitedPerPlugin(t *testing.T) {
	gate := make(chan struct{})
	calls := &atomic.Int32{}
	kr, qs := newDetachTestResolver(t, maxDetachedListingsPerPlugin+2, delayedListEngine{calls: calls, gate: gate})
	ctx := context.Background()

	for i := 0; i < maxDetachedListingsPerPlugin; i++ {
		q := qs[i]
		q.Detach = true
		if res, err := kr.ResolveSourcesWithResult(ctx, "plug", q); err != nil || !res.Started {
			t.Fatalf("listing %d = %+v err=%v, want started", i, res, err)
		}
	}
	over := qs[maxDetachedListingsPerPlugin]
	over.Detach = true
	if _, err := kr.ResolveSourcesWithResult(ctx, "plug", over); !errors.Is(err, plugins.ErrRateLimited) {
		t.Fatalf("listing over the limit: err=%v, want ErrRateLimited", err)
	}
	// Joining a listing that already runs is free, and another plugin has
	// its own allowance.
	again := qs[0]
	again.Detach = true
	if res, err := kr.ResolveSourcesWithResult(ctx, "plug", again); err != nil || !res.Started {
		t.Fatalf("joining a running listing = %+v err=%v, want started", res, err)
	}
	if res, err := kr.ResolveSourcesWithResult(ctx, "other", over); err != nil || !res.Started {
		t.Fatalf("other plugin = %+v err=%v, want started", res, err)
	}
	// A plain call is not limited.
	plain := make(chan error, 1)
	go func() {
		_, err := kr.ResolveSourcesWithResult(ctx, "plug", qs[maxDetachedListingsPerPlugin+1])
		plain <- err
	}()

	close(gate)
	deadline := time.Now().Add(5 * time.Second)
	for {
		kr.sourceFlightMu.Lock()
		held := kr.detachedListings["plug"]
		kr.sourceFlightMu.Unlock()
		if held == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("detached slots still held after the listings finished: %d", held)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := <-plain; err != nil {
		t.Fatalf("plain call: %v", err)
	}
	if res, err := kr.ResolveSourcesWithResult(ctx, "plug", over); err != nil || res.Started || len(res.Candidates) != 1 {
		t.Fatalf("after the slots free up = %+v err=%v, want the cached files", res, err)
	}
}

func TestReleaseFilesWithoutDetachWaits(t *testing.T) {
	const delay = 150 * time.Millisecond
	kr, qs := newDetachTestResolver(t, 1, delayedListEngine{delay: delay, calls: &atomic.Int32{}})
	start := time.Now()
	res, err := kr.ResolveSourcesWithResult(context.Background(), "plug", qs[0])
	if err != nil || res.Started || len(res.Candidates) != 1 || len(res.Candidates[0].Files) != 1 {
		t.Fatalf("plain release_files = %+v err=%v", res, err)
	}
	if time.Since(start) < delay {
		t.Fatalf("plain release_files returned before the listing finished")
	}
}

func TestReleaseFilesTimeoutReturnsStartedAndJoins(t *testing.T) {
	gate := make(chan struct{})
	calls := &atomic.Int32{}
	kr, qs := newDetachTestResolver(t, 1, delayedListEngine{calls: calls, gate: gate})
	ctx := context.Background()

	q := qs[0]
	q.TimeoutMS = 50
	start := time.Now()
	res, err := kr.ResolveSourcesWithResult(ctx, "plug", q)
	took := time.Since(start)
	if err != nil || !res.Started || len(res.Candidates) != 0 {
		t.Fatalf("capped listing = %+v err=%v, want started with no candidates", res, err)
	}
	if took < releaseFilesWaitFloor || took > 2*time.Second {
		t.Fatalf("capped listing took %v, want about the %v floor", took, releaseFilesWaitFloor)
	}

	// A second capped call joins the running flight and expires again.
	res, err = kr.ResolveSourcesWithResult(ctx, "plug", q)
	if err != nil || !res.Started {
		t.Fatalf("second capped listing = %+v err=%v, want started", res, err)
	}

	// An uncapped call with the same flags joins the same flight and gets
	// the files once it finishes; the listing ran once.
	done := make(chan core.SourceResolveResult, 1)
	go func() {
		r, _ := kr.ResolveSourcesWithResult(ctx, "plug", qs[0])
		done <- r
	}()
	close(gate)
	select {
	case r := <-done:
		if r.Started || len(r.Candidates) != 1 || len(r.Candidates[0].Files) != 1 {
			t.Fatalf("joined call = %+v, want the files", r)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("joined call did not finish")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("engine listed %d times, want 1", got)
	}
}

func TestReleaseFilesTimeoutFinishingInTimeReturnsFiles(t *testing.T) {
	kr, qs := newDetachTestResolver(t, 1, delayedListEngine{delay: 20 * time.Millisecond, calls: &atomic.Int32{}})
	q := qs[0]
	q.TimeoutMS = 5000
	res, err := kr.ResolveSourcesWithResult(context.Background(), "plug", q)
	if err != nil || res.Started || len(res.Candidates) != 1 || len(res.Candidates[0].Files) != 1 {
		t.Fatalf("listing within the cap = %+v err=%v, want the files", res, err)
	}
}

func TestReleaseFilesTimeoutWaitsWithoutTimeoutMS(t *testing.T) {
	const delay = 400 * time.Millisecond
	kr, qs := newDetachTestResolver(t, 1, delayedListEngine{delay: delay, calls: &atomic.Int32{}})
	start := time.Now()
	res, err := kr.ResolveSourcesWithResult(context.Background(), "plug", qs[0])
	if err != nil || res.Started || len(res.Candidates) != 1 {
		t.Fatalf("uncapped release_files = %+v err=%v", res, err)
	}
	if time.Since(start) < delay {
		t.Fatalf("uncapped release_files returned before the listing finished")
	}
}

func TestReleaseFilesTimeoutStopsBeforeContextDeadline(t *testing.T) {
	gate := make(chan struct{})
	defer close(gate)
	kr, qs := newDetachTestResolver(t, 1, delayedListEngine{calls: &atomic.Int32{}, gate: gate})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	q := qs[0]
	q.TimeoutMS = 60000
	start := time.Now()
	res, err := kr.ResolveSourcesWithResult(ctx, "plug", q)
	took := time.Since(start)
	if err != nil || !res.Started || len(res.Candidates) != 0 {
		t.Fatalf("listing under a 2 s deadline = %+v err=%v, want started", res, err)
	}
	if took >= 1900*time.Millisecond || ctx.Err() != nil {
		t.Fatalf("returned after %v (ctx err %v), want before the 2 s deadline", took, ctx.Err())
	}
}

func TestReleaseFilesWaitBudget(t *testing.T) {
	now := time.Now()
	bg := context.Background()
	if got := releaseFilesWaitBudget(bg, now, 0); got != 0 {
		t.Fatalf("no timeoutMs = %v, want 0", got)
	}
	if got := releaseFilesWaitBudget(bg, now, -5); got != 0 {
		t.Fatalf("negative timeoutMs = %v, want 0", got)
	}
	if got := releaseFilesWaitBudget(bg, now, 4000); got != 4*time.Second {
		t.Fatalf("no deadline = %v, want 4s", got)
	}
	if got := releaseFilesWaitBudget(bg, now, 100); got != releaseFilesWaitFloor {
		t.Fatalf("tiny timeoutMs = %v, want the floor", got)
	}
	dctx, cancel := context.WithDeadline(bg, now.Add(10*time.Second))
	defer cancel()
	if got := releaseFilesWaitBudget(dctx, now, 60000); got != 8500*time.Millisecond {
		t.Fatalf("deadline 10s = %v, want 8.5s", got)
	}
	if got := releaseFilesWaitBudget(dctx, now, 2000); got != 2*time.Second {
		t.Fatalf("timeoutMs under deadline = %v, want 2s", got)
	}
	sctx, cancel2 := context.WithDeadline(bg, now.Add(time.Second))
	defer cancel2()
	if got := releaseFilesWaitBudget(sctx, now, 60000); got != releaseFilesWaitFloor {
		t.Fatalf("deadline 1s = %v, want the floor", got)
	}
}
