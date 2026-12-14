package playback

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
)

func TestPreResolveReusedWithoutLiveSessionOrHistory(t *testing.T) {
	h := newHarness(t, []*fakeRelease{mkv("r1", 2<<30, 90*time.Minute)}, []string{"r1"})
	// Keep the first warm in flight while the second asks: the per-user
	// budget counts warms that are still running.
	h.resolver.mu.Lock()
	h.resolver.delay = 200 * time.Millisecond
	h.resolver.mu.Unlock()
	caps := defaultCaps("client")
	if !h.m.Prewarm(context.Background(), owner, movieKey, caps, core.PrewarmOptions{Reason: core.PrewarmDetail}) {
		t.Fatal("first warm skipped")
	}
	if h.m.Prewarm(context.Background(), owner, movie2, caps, core.PrewarmOptions{Reason: core.PrewarmDetail}) {
		t.Fatal("per-user budget ignored")
	}
	h.m.mu.Lock()
	e := h.m.warm[identity{userID: owner.ID, clientID: caps.ClientID, key: movieKey}]
	h.m.mu.Unlock()
	select {
	case <-e.done:
	case <-time.After(time.Second):
		t.Fatal("warm did not complete")
	}
	if len(h.m.Sessions()) != 0 {
		t.Fatal("speculation created live session")
	}
	// Metadata omits decision-only codec and bandwidth hints. The same profile
	// must reuse its release and probe even several minutes later.
	h.clock.Advance(35 * time.Minute)
	caps.MaxBitrateKbps = 20000
	caps.VideoCodecs = []string{"h264"}
	if info, ok := h.m.WarmProbeInfo(owner, caps, movieKey); !ok || info.Estimated {
		t.Fatalf("warm probe expired before 60m TTL: ok=%v info=%+v", ok, info)
	}
	ps, err := h.m.Prepare(context.Background(), owner, movieKey, caps)
	if err != nil {
		t.Fatal(err)
	}
	if ps.Resolution.Release.ID != "r1" {
		t.Fatalf("wrong warm release %+v", ps)
	}
	// Consuming the warm resolution for playback must retain the probed
	// tracks in WarmProbeInfo for subsequent detail-page refreshes.
	if info, ok := h.m.WarmProbeInfo(owner, caps, movieKey); !ok || info.Estimated {
		t.Fatalf("WarmProbeInfo lost probed tracks after Prepare consumed warm resolution: ok=%v info=%+v", ok, info)
	}
	h.resolver.mu.Lock()
	calls := h.resolver.calls
	h.resolver.mu.Unlock()
	h.tr.mu.Lock()
	probes := h.tr.probes
	h.tr.mu.Unlock()
	if probes != 1 {
		t.Fatalf("warm probe was repeated: %d", probes)
	}
	if calls != 1 {
		t.Fatalf("resolved again: %d calls", calls)
	}
}

func TestSurfaceVersionUsesMatchingWarmProbe(t *testing.T) {
	h := newHarness(t, []*fakeRelease{mkv("r1", 2<<30, 90*time.Minute)}, []string{"r1"})
	caps := defaultCaps("client")
	caps.Protocol = "jellyfin"
	if !h.m.Prewarm(context.Background(), owner, movieKey, caps, core.PrewarmOptions{Reason: core.PrewarmDetail}) {
		t.Fatal("warm skipped")
	}
	h.m.mu.Lock()
	e := h.m.warm[identity{userID: owner.ID, clientID: caps.ClientID, key: movieKey, surface: "jellyfin"}]
	h.m.mu.Unlock()
	if e == nil {
		t.Fatal("surface warm missing")
	}
	select {
	case <-e.done:
	case <-time.After(time.Second):
		t.Fatal("warm did not complete")
	}
	ps, err := h.m.PrepareSurface(context.Background(), owner, movieKey, caps, "r1", true)
	if err != nil {
		t.Fatal(err)
	}
	if ps.Resolution == nil || ps.Resolution.Release.ID != "r1" {
		t.Fatal("exact source changed")
	}
	h.resolver.mu.Lock()
	calls := h.resolver.calls
	h.resolver.mu.Unlock()
	h.tr.mu.Lock()
	probes := h.tr.probes
	h.tr.mu.Unlock()
	if calls != 1 || probes != 1 {
		t.Fatalf("matching warm repeated resolve/probe: %d/%d", calls, probes)
	}
}

func TestWaitWarmProbeWaitsForInFlightDetailWarmup(t *testing.T) {
	h := newHarness(t, []*fakeRelease{mkv("r1", 2<<30, 90*time.Minute)}, []string{"r1"})
	h.resolver.mu.Lock()
	h.resolver.delay = 80 * time.Millisecond
	h.resolver.mu.Unlock()
	caps := defaultCaps("client")
	if !h.m.Prewarm(context.Background(), owner, movieKey, caps, core.PrewarmOptions{Reason: core.PrewarmDetail}) {
		t.Fatal("detail prewarm skipped")
	}
	info, ok := h.m.WaitWarmProbe(context.Background(), owner, caps, movieKey, time.Second)
	if !ok || info.Estimated || len(info.Streams) == 0 {
		t.Fatalf("WaitWarmProbe did not return probed streams: ok=%v info=%+v", ok, info)
	}
}

func TestCachePolicyCanDisableSpeculation(t *testing.T) {
	for _, mode := range []string{"off", "detail", "all"} {
		t.Run(mode, func(t *testing.T) {
			h := newHarness(t, []*fakeRelease{mkv("r1", 2<<30, 90*time.Minute)}, []string{"r1"})
			cfg := h.m.config()
			switch mode {
			case "off":
				cfg.Cache.Mode = "off"
			case "detail":
				cfg.Cache.DetailWarmup = "off"
			case "all":
				cfg.Cache.DisableSpeculation = true
			}
			h.m.SetConfig(cfg)
			if h.m.Prewarm(context.Background(), owner, movieKey, defaultCaps("client"), core.PrewarmOptions{Reason: core.PrewarmDetail}) {
				t.Fatal("disabled warm was admitted")
			}
			h.resolver.mu.Lock()
			defer h.resolver.mu.Unlock()
			if h.resolver.calls != 0 {
				t.Fatal("disabled warming reached resolver")
			}
		})
	}
}

type openingPrefetchFailure struct {
	core.Engine
	err      error
	finished chan context.Context
}

func (e *openingPrefetchFailure) Prefetch(ctx context.Context, _ string, _ []byte, _, _ int64) error {
	e.finished <- ctx
	return e.err
}

func TestPrewarmRejectsMissingOpeningButNotTransientFailure(t *testing.T) {
	for _, permanent := range []bool{true, false} {
		name := "transient"
		failure := context.DeadlineExceeded
		if permanent {
			name = "missing"
			failure = core.ErrArticleMissing
		}
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, []*fakeRelease{mkv("r1", 2<<30, 90*time.Minute)}, []string{"r1"})
			engine := &openingPrefetchFailure{Engine: h.engine, err: failure, finished: make(chan context.Context, 1)}
			h.m.deps.Engine = engine
			if !h.m.Prewarm(context.Background(), owner, movieKey, defaultCaps("client"), core.PrewarmOptions{Reason: core.PrewarmDetail}) {
				t.Fatal("warm skipped")
			}
			select {
			case ctx := <-engine.finished:
				select {
				case <-ctx.Done():
				case <-time.After(2 * time.Second):
					t.Fatal("warm did not finish")
				}
			case <-time.After(2 * time.Second):
				t.Fatal("prefetch not reached")
			}
			// Warm cancellation happens after rejection processing.
			h.resolver.mu.Lock()
			_, bad := h.resolver.bad["r1"]
			h.resolver.mu.Unlock()
			h.m.mu.Lock()
			_, warm := h.m.warm[identity{userID: owner.ID, clientID: "client", key: movieKey}]
			h.m.mu.Unlock()
			if bad != permanent || warm == permanent {
				t.Fatalf("bad=%v warm=%v permanent=%v", bad, warm, permanent)
			}
		})
	}
}

type holdPrefetch struct {
	core.Engine
	hold chan struct{}
}

func (e *holdPrefetch) Prefetch(ctx context.Context, _ string, _ []byte, _, _ int64) error {
	select {
	case <-e.hold:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestPrepareDoesNotWaitForUsenetOpeningPrefetch(t *testing.T) {
	h := newHarness(t, []*fakeRelease{mkv("r1", 2<<20, time.Minute)}, []string{"r1"})
	hold := make(chan struct{})
	h.m.deps.Engine = &holdPrefetch{Engine: h.engine, hold: hold}
	t.Cleanup(func() { close(hold) })
	if !h.m.Prewarm(context.Background(), owner, movieKey, defaultCaps("client"), core.PrewarmOptions{Reason: core.PrewarmDetail}) {
		t.Fatal("warm skipped")
	}
	h.m.mu.Lock()
	e := h.m.warm[identity{userID: owner.ID, clientID: "client", key: movieKey}]
	h.m.mu.Unlock()
	if e == nil {
		t.Fatal("no warm entry")
	}
	select {
	case <-e.done:
	case <-time.After(2 * time.Second):
		t.Fatal("probe did not publish")
	}
	ps, err := h.m.Prepare(context.Background(), owner, movieKey, defaultCaps("client"))
	if err != nil {
		t.Fatal(err)
	}
	if ps.Resolution == nil || ps.Resolution.Release.ID != "r1" {
		t.Fatalf("prepare %+v", ps)
	}
}

func TestWaitWarmProbeStopsAtTheCallerBudget(t *testing.T) {
	user := &core.User{ID: 9}
	caps := core.ClientCaps{ClientID: "adult"}
	key := core.MovieKey(10004)
	done := make(chan struct{})
	m := &Manager{now: time.Now, warm: map[identity]*warmEntry{}}
	m.warm[identity{userID: user.ID, clientID: caps.ClientID, key: key}] = &warmEntry{
		done: done, expires: time.Now().Add(time.Minute),
	}
	_, ok := m.WaitWarmProbe(context.Background(), user, caps, key, 30*time.Millisecond)
	if ok {
		t.Fatal("unfinished probe was treated as ready")
	}
	close(done)
}

func TestBrowsePrewarmOpensWithoutPrefetch(t *testing.T) {
	h := newHarness(t, []*fakeRelease{mkv("r1", 2<<30, 90*time.Minute)}, []string{"r1"})
	caps := defaultCaps("browse")
	if !h.m.Prewarm(context.Background(), owner, movieKey, caps, core.PrewarmOptions{Reason: core.PrewarmBrowse}) {
		t.Fatal("browse warm skipped")
	}
	waitWarm(t, h, owner.ID, "browse", movieKey)
	h.engine.mu.Lock()
	n := len(h.engine.prefetch)
	h.engine.mu.Unlock()
	if n != 0 {
		t.Fatalf("browse warm prefetched %d times", n)
	}
	if info, ok := h.m.WarmProbeInfo(owner, caps, movieKey); !ok || info.Estimated {
		t.Fatalf("browse warm did not publish a probe: ok=%v info=%+v", ok, info)
	}
}

func TestMetadataProbeWithoutPrefetchOrPlaybackSession(t *testing.T) {
	for _, active := range []bool{false, true} {
		t.Run(fmt.Sprint(active), func(t *testing.T) {
			h := newHarness(t, []*fakeRelease{mkv("r1", 2<<30, 90*time.Minute)}, []string{"r1"}, withNativeProbe(func(ctx context.Context, src core.MediaSource) (*core.MediaInfo, error) {
				if _, err := src.ReadAt(make([]byte, 64), 0); err != nil {
					return nil, err
				}
				info := nativeInfo(src)
				info.Duration = 90 * time.Minute
				info.Streams = append(info.Streams, core.StreamInfo{Index: 2, Type: "subtitle", Codec: "subrip", Language: "en"}, core.StreamInfo{Index: 3, Type: "subtitle", Codec: "hdmv_pgs_subtitle", Language: "en"})
				return info, nil
			}, nil))
			caps := defaultCaps("shield")
			if active {
				if _, err := h.m.Prepare(context.Background(), owner, movie2, defaultCaps("other")); err != nil {
					t.Fatal(err)
				}
			}
			before := len(h.m.Sessions())
			if err := h.m.ProbeMetadata(context.Background(), owner, movieKey, caps); err != nil {
				t.Fatal(err)
			}
			if info, ok := h.m.WarmProbeInfo(owner, caps, movieKey); !ok || info.Estimated || len(info.Streams) != 4 {
				t.Fatalf("missing exact pre-play facts: %v %+v", ok, info)
			}
			if len(h.m.Sessions()) != before {
				t.Fatal("metadata created session")
			}
			h.engine.mu.Lock()
			n := len(h.engine.prefetch)
			h.engine.mu.Unlock()
			if n != 0 {
				t.Fatalf("metadata prefetched video: %d", n)
			}
			resolves, probes := counts(h)
			if err := h.m.ProbeMetadata(context.Background(), owner, movieKey, caps); err != nil {
				t.Fatal(err)
			}
			r, p := counts(h)
			if r != resolves || p != probes {
				t.Fatal("repeated metadata repeated probe")
			}
		})
	}
}

func TestMetadataProbeRespectsDisabledSettings(t *testing.T) {
	for _, mode := range []string{"detail-off", "speculation-off", "cache-off"} {
		t.Run(mode, func(t *testing.T) {
			h := newHarness(t, []*fakeRelease{mkv("r1", 2<<20, time.Minute)}, []string{"r1"})
			cfg := h.m.config()
			switch mode {
			case "detail-off":
				cfg.Cache.DetailWarmup = "off"
			case "speculation-off":
				cfg.Cache.DisableSpeculation = true
			case "cache-off":
				cfg.Cache.Mode = "off"
			}
			h.m.SetConfig(cfg)
			if err := h.m.ProbeMetadata(t.Context(), owner, movieKey, defaultCaps("shield")); err == nil {
				t.Fatal("uncached disabled probe reported success")
			}
			if r, p := counts(h); r != 0 || p != 0 {
				t.Fatalf("disabled probe resolved/probed: %d/%d", r, p)
			}
		})
	}
}

// failingOpening fails the warm-up's opening prefetch once with a transient
// error; later prefetches (Play's own) succeed.
type failingOpening struct {
	core.Engine
	failed   chan context.Context
	attempts atomic.Int32
}

func (e *failingOpening) Prefetch(ctx context.Context, release string, nzb []byte, off, n int64) error {
	if e.attempts.Add(1) == 1 {
		e.failed <- ctx
		return context.DeadlineExceeded
	}
	return e.Engine.Prefetch(ctx, release, nzb, off, n)
}

// A usenet warm-up publishes its source before it proves the opening. When
// that proof fails transiently, the entry stays for the detail page, but a
// Play that joins it (promoted by a play-metadata request) must not wait on
// the warm-up that already ended. Before, Play waited until its own context
// ended, on every attempt, for the entry's hour-long lifetime (#779).
func TestPlayDoesNotWaitOnAWarmUpWhoseOpeningFailed(t *testing.T) {
	h := newHarness(t, []*fakeRelease{mkv("r1", 2<<30, 90*time.Minute)}, []string{"r1"})
	h.resolver.mu.Lock()
	h.resolver.candidates[0].Protocol = core.ProtocolUsenet
	h.resolver.mu.Unlock()
	engine := &failingOpening{Engine: h.engine, failed: make(chan context.Context, 1)}
	h.m.deps.Engine = engine
	caps := defaultCaps("appletv")
	if !h.m.Prewarm(context.Background(), owner, movieKey, caps, core.PrewarmOptions{Reason: core.PrewarmDetail}) {
		t.Fatal("warm skipped")
	}
	select {
	case ctx := <-engine.failed:
		<-ctx.Done() // the warm-up has returned
	case <-time.After(10 * time.Second):
		t.Fatal("opening prefetch not reached")
	}
	id := identity{userID: owner.ID, clientID: caps.ClientID, key: movieKey, surface: h.m.playbackSurface(string(caps.Protocol))}
	h.m.mu.Lock()
	e := h.m.warm[id]
	h.m.mu.Unlock()
	if e == nil {
		t.Fatal("a transient opening failure dropped the warm entry")
	}
	e.markPromoted() // a play-metadata request joined it while it ran

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ps, err := h.m.Prepare(ctx, owner, movieKey, caps)
	if err != nil {
		t.Fatalf("Prepare waited on the failed warm-up: %v", err)
	}
	if ps.Resolution == nil || ps.Resolution.Release.ID != "r1" {
		t.Fatalf("resolution = %+v", ps.Resolution)
	}
}

func TestWarmResyncCancelsUnclaimedWork(t *testing.T) {
	unclaimed, claimed := &warmEntry{}, &warmEntry{}
	if !claimed.claimOpening() {
		t.Fatal("Play could not claim the opening")
	}
	defer claimed.releaseOpeningClaim()
	opening, cancelOpening := context.WithCancel(context.Background())
	defer cancelOpening()
	claimed.setCancel(cancelOpening)
	claimed.extrasOwner, claimed.extrasCancel = context.WithCancel(context.Background())
	defer claimed.extrasCancel()

	m := &Manager{warm: map[identity]*warmEntry{
		{key: movieKey}: unclaimed,
		{key: movie2}:   claimed,
	}}
	m.applyTitleInvalidation(context.Background(), nil, true)

	lateOpening, cancelLateOpening := context.WithCancel(context.Background())
	defer cancelLateOpening()
	unclaimed.setCancel(cancelLateOpening)
	if lateOpening.Err() == nil || claimed.extrasOwner.Err() == nil {
		t.Fatal("resync allowed unclaimed work to start after removal")
	}
	if opening.Err() != nil {
		t.Fatal("resync cancelled the opening Play had claimed")
	}
	if len(m.warm) != 0 {
		t.Fatal("resync retained warm entries")
	}
}

func prefetchCalls(h *harness) []prefetchCall {
	h.engine.mu.Lock()
	defer h.engine.mu.Unlock()
	return append([]prefetchCall(nil), h.engine.prefetch...)
}

func waitPrefetchCalls(t *testing.T, h *harness, n int) []prefetchCall {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		if calls := prefetchCalls(h); len(calls) >= n || time.Now().After(deadline) {
			return calls
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A detail page warms the probe of the episode but no bytes. The next-episode
// job must not call that preparation done: the copy that plays would start
// with a cold head and tail (build 30, 2026-12-07 incident).
func TestNextEpisodePrewarmWarmsHeadOfMetadataOnlyEntry(t *testing.T) {
	h := newHarness(t, []*fakeRelease{mkv("r1", 2<<30, 90*time.Minute)}, []string{"r1"})
	caps := defaultCaps("client")
	if !h.m.Prewarm(context.Background(), owner, movieKey, caps, core.PrewarmOptions{Reason: core.PrewarmDetail, MetadataOnly: true}) {
		t.Fatal("metadata warm skipped")
	}
	waitWarm(t, h, owner.ID, "client", movieKey)
	if n := len(prefetchCalls(h)); n != 0 {
		t.Fatalf("metadata warm prefetched %d times", n)
	}
	if !h.m.Prewarm(context.Background(), owner, movieKey, caps, core.PrewarmOptions{Reason: core.PrewarmNextEpisode, DuringPlayback: true, PrefetchBytes: 48 << 20}) {
		t.Fatal("next-episode preparation treated a bytes-less warm entry as present")
	}
	calls := waitPrefetchCalls(t, h, 1)
	if len(calls) != 1 || calls[0].ReleaseID != "r1" || calls[0].Offset != 0 || calls[0].Length <= 0 {
		t.Fatalf("prefetch calls = %+v, want one head prefetch of r1 from offset 0", calls)
	}
	// The head is now planned: a second request does no double work.
	if h.m.Prewarm(context.Background(), owner, movieKey, caps, core.PrewarmOptions{Reason: core.PrewarmNextEpisode, DuringPlayback: true, PrefetchBytes: 48 << 20}) {
		t.Fatal("second next-episode preparation repeated the work")
	}
	time.Sleep(50 * time.Millisecond)
	if n := len(prefetchCalls(h)); n != 1 {
		t.Fatalf("prefetch calls = %d, want 1", n)
	}
	// The warmed entry is the one Play takes.
	resolves0, probes0 := counts(h)
	ps, err := h.m.Prepare(context.Background(), owner, movieKey, caps)
	if err != nil {
		t.Fatal(err)
	}
	if ps.Resolution.Release.ID != "r1" {
		t.Fatalf("wrong release %+v", ps)
	}
	if resolves, probes := counts(h); resolves != resolves0 || probes != probes0 {
		t.Fatalf("Prepare after the upgrade called backends: resolves %d->%d probes %d->%d", resolves0, resolves, probes0, probes)
	}
}

// The same request while the metadata warm-up is still resolving makes that
// warm-up pull the opening bytes when it publishes.
func TestNextEpisodePrewarmUpgradesMetadataEntryStillResolving(t *testing.T) {
	h := newHarness(t, []*fakeRelease{mkv("r1", 2<<30, 90*time.Minute)}, []string{"r1"})
	h.resolver.mu.Lock()
	h.resolver.delay = 150 * time.Millisecond
	h.resolver.mu.Unlock()
	caps := defaultCaps("client")
	if !h.m.Prewarm(context.Background(), owner, movieKey, caps, core.PrewarmOptions{Reason: core.PrewarmDetail, MetadataOnly: true}) {
		t.Fatal("metadata warm skipped")
	}
	if !h.m.Prewarm(context.Background(), owner, movieKey, caps, core.PrewarmOptions{Reason: core.PrewarmNextEpisode, DuringPlayback: true, PrefetchBytes: 48 << 20}) {
		t.Fatal("next-episode preparation ignored an in-flight bytes-less warm entry")
	}
	waitWarm(t, h, owner.ID, "client", movieKey)
	calls := waitPrefetchCalls(t, h, 1)
	if len(calls) != 1 || calls[0].ReleaseID != "r1" || calls[0].Offset != 0 || calls[0].Length <= 0 {
		t.Fatalf("prefetch calls = %+v, want one head prefetch of r1 from offset 0", calls)
	}
}

// A warm entry that already prefetched its opening is not warmed twice.
func TestNextEpisodePrewarmKeepsFullyWarmedEntry(t *testing.T) {
	h := newHarness(t, []*fakeRelease{mkv("r1", 2<<30, 90*time.Minute)}, []string{"r1"})
	caps := defaultCaps("client")
	if !h.m.Prewarm(context.Background(), owner, movieKey, caps, core.PrewarmOptions{Reason: core.PrewarmPostPlay, DuringPlayback: true}) {
		t.Fatal("warm skipped")
	}
	waitWarm(t, h, owner.ID, "client", movieKey)
	if calls := waitPrefetchCalls(t, h, 1); len(calls) != 1 {
		t.Fatalf("prefetch calls = %+v, want 1", calls)
	}
	if h.m.Prewarm(context.Background(), owner, movieKey, caps, core.PrewarmOptions{Reason: core.PrewarmNextEpisode, DuringPlayback: true, PrefetchBytes: 48 << 20}) {
		t.Fatal("next-episode preparation repeated a full warm entry")
	}
	time.Sleep(50 * time.Millisecond)
	if n := len(prefetchCalls(h)); n != 1 {
		t.Fatalf("prefetch calls = %d, want 1", n)
	}
}

type ctxPrefetch struct {
	core.Engine
	err  error // nil: block until the context ends
	seen chan context.Context
}

func (e *ctxPrefetch) Prefetch(ctx context.Context, _ string, _ []byte, _, _ int64) error {
	e.seen <- ctx
	if e.err != nil {
		return e.err
	}
	<-ctx.Done()
	return ctx.Err()
}

func headWarmEntry(t *testing.T, h *harness, engine *ctxPrefetch) (*warmEntry, identity, context.Context) {
	t.Helper()
	h.m.deps.Engine = engine
	caps := defaultCaps("client")
	if !h.m.Prewarm(context.Background(), owner, movieKey, caps, core.PrewarmOptions{Reason: core.PrewarmDetail, MetadataOnly: true}) {
		t.Fatal("metadata warm skipped")
	}
	waitWarm(t, h, owner.ID, "client", movieKey)
	if !h.m.Prewarm(context.Background(), owner, movieKey, caps, core.PrewarmOptions{Reason: core.PrewarmNextEpisode, DuringPlayback: true, PrefetchBytes: 48 << 20}) {
		t.Fatal("head warm not started")
	}
	id := identity{userID: owner.ID, clientID: "client", key: movieKey}
	h.m.mu.Lock()
	e := h.m.warm[id]
	h.m.mu.Unlock()
	if e == nil {
		t.Fatal("no warm entry")
	}
	select {
	case ctx := <-engine.seen:
		return e, id, ctx
	case <-time.After(2 * time.Second):
		t.Fatal("head prefetch not reached")
	}
	return nil, id, nil
}

// The head warm is an optional warm read: it carries the extras marker and
// stops when foreground play revokes the entry's extras.
func TestWarmEntryHeadYieldsToForegroundPlay(t *testing.T) {
	h := newHarness(t, []*fakeRelease{mkv("r1", 2<<30, 90*time.Minute)}, []string{"r1"})
	e, id, ctx := headWarmEntry(t, h, &ctxPrefetch{Engine: h.engine, seen: make(chan context.Context, 1)})
	if !core.IsWarmExtras(ctx) {
		t.Fatal("head warm lacks the warm-extras marker")
	}
	if ctx.Err() != nil {
		t.Fatal("head warm ended before foreground play")
	}
	h.m.mu.Lock()
	h.m.admitForegroundWarmLocked(id)
	h.m.mu.Unlock()
	select {
	case <-ctx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("foreground play did not stop the head warm")
	}
	if e.extrasOwner.Err() == nil {
		t.Fatal("extras not revoked")
	}
}

// A permanent failure of the head warm removes the entry through the warm
// removal helper, which cancels its extras.
func TestWarmEntryHeadPermanentFailureCancelsExtras(t *testing.T) {
	h := newHarness(t, []*fakeRelease{mkv("r1", 2<<30, 90*time.Minute)}, []string{"r1"})
	e, id, _ := headWarmEntry(t, h, &ctxPrefetch{Engine: h.engine, err: core.ErrArticleMissing, seen: make(chan context.Context, 1)})
	deadline := time.Now().Add(2 * time.Second)
	for e.extrasOwner.Err() == nil && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if e.extrasOwner.Err() == nil {
		t.Fatal("extras of the rejected entry were not cancelled")
	}
	h.m.mu.Lock()
	_, present := h.m.warm[id]
	h.m.mu.Unlock()
	if present {
		t.Fatal("rejected entry still in the warm map")
	}
}
