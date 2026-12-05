package adapters

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/pluginitems"
	"github.com/braedonsaunders/ether/internal/store"
)

type upgradeRig struct {
	t     *testing.T
	r     *KindResolver
	items *pluginitems.Service

	mu     sync.Mutex
	clock  time.Time
	sleeps []time.Duration
	asks   int
	ctxs   []context.Context
	answer func(n int) (kindResolveResult, error)
	onWait func(n int) // called under no lock after sleep n (1-based)
	held   atomic.Bool
}

func newUpgradeRig(t *testing.T) *upgradeRig {
	t.Helper()
	ctx := t.Context()
	items, err := pluginitems.New(ctx, store.OpenTest(t), pluginitems.Options{})
	if err != nil {
		t.Fatal(err)
	}
	g := &upgradeRig{t: t, items: items, clock: time.Unix(1_800_000_000, 0)}
	g.r = NewKindResolver(KindResolverDeps{Items: items, PluginNZBs: savedWinnerNZBStub{},
		KindKeyHeld: func(core.RatingKey) bool { return g.held.Load() }})
	t.Cleanup(g.r.Close)
	g.r.upgrader.now = func() time.Time {
		g.mu.Lock()
		defer g.mu.Unlock()
		return g.clock
	}
	g.r.upgrader.sleep = func(ctx context.Context, d time.Duration) error {
		g.mu.Lock()
		g.clock = g.clock.Add(d)
		g.sleeps = append(g.sleeps, d)
		n := len(g.sleeps)
		g.mu.Unlock()
		if g.onWait != nil {
			g.onWait(n)
		}
		return ctx.Err()
	}
	g.r.upgrader.ask = func(ctx context.Context, _ *KindResolver, _ *upgradeJob) (kindResolveResult, error) {
		g.mu.Lock()
		g.asks++
		n := g.asks
		g.ctxs = append(g.ctxs, ctx)
		g.mu.Unlock()
		return g.answer(n)
	}
	return g
}

func (g *upgradeRig) askCount() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.asks
}

func (g *upgradeRig) advance(d time.Duration) {
	g.mu.Lock()
	g.clock = g.clock.Add(d)
	g.mu.Unlock()
}

func upItem(id string) core.KindItem {
	return core.KindItem{Ref: core.NewItemRef("plugin.up", "music", id), Key: core.RatingKey(core.PluginKeyBase + 7), ID: id, Title: "Song"}
}

func upSrc(id string, provisional bool) core.PlayableSource {
	return core.PlayableSource{ID: id, Pattern: "direct", URL: "https://m.example/" + id, MIME: "audio/flac", Provisional: provisional}
}

func (g *upgradeRig) start(item core.KindItem, winner core.PlayableSource) {
	g.t.Helper()
	rec := pluginitems.KindRecord{PluginID: "plugin.up"}
	g.r.upgrader.maybeStart(context.Background(), g.r, rec, core.Library{Key: "lib"}, item, nil, winner)
	g.r.flightWG.Wait() // the loop is tracked like a flight
}

func (g *upgradeRig) saveWinner(item core.KindItem, w core.PlayableSource) {
	g.t.Helper()
	if err := g.items.SavePartResolution(g.t.Context(), item.Ref, nil, w); err != nil {
		g.t.Fatal(err)
	}
}

func (g *upgradeRig) saved(item core.KindItem) (core.PlayableSource, bool) {
	g.t.Helper()
	src, found, _, err := g.items.GetPartResolutionForOpen(g.t.Context(), item.Ref, nil)
	if err != nil {
		g.t.Fatal(err)
	}
	return src, found
}

func res(srcs ...core.PlayableSource) (kindResolveResult, error) {
	return kindResolveResult{sources: srcs}, nil
}

// With no provisional source nothing runs: no goroutine, no ask, no state.
func TestUpgradeNeverStartsForNonProvisional(t *testing.T) {
	g := newUpgradeRig(t)
	g.answer = func(int) (kindResolveResult, error) { return res() }
	item := upItem("a")
	g.start(item, upSrc("flac", false))
	if g.askCount() != 0 || len(g.sleeps) != 0 || len(g.r.upgrader.last) != 0 || len(g.r.upgrader.running) != 0 {
		t.Fatalf("non-provisional winner started work: asks=%d sleeps=%v tracked=%d", g.askCount(), g.sleeps, len(g.r.upgrader.last))
	}
}

// Speculative opens (prewarm, probes) never start a loop.
func TestUpgradeSkipsSpeculativeOpen(t *testing.T) {
	g := newUpgradeRig(t)
	g.answer = func(int) (kindResolveResult, error) { return res() }
	rec := pluginitems.KindRecord{PluginID: "plugin.up"}
	g.r.upgrader.maybeStart(core.WithUnattendedSearch(context.Background()), g.r, rec, core.Library{}, upItem("a"), nil, upSrc("mp3", true))
	g.r.flightWG.Wait()
	if g.askCount() != 0 || len(g.r.upgrader.last) != 0 {
		t.Fatal("speculative open started a loop")
	}
}

// A FLAC-led answer releases: winner row and memory candidates go, the new
// list is stored without the old winner, one loop, the ask carries its marks.
func TestUpgradeReleasesOnLosslessLead(t *testing.T) {
	g := newUpgradeRig(t)
	item := upItem("a")
	mp3 := upSrc("mp3", true)
	g.saveWinner(item, mp3)
	g.r.storeCandidates(flightKeyForItem(item.Ref, nil), []core.PlayableSource{mp3})
	flac := upSrc("flac", false)
	g.answer = func(n int) (kindResolveResult, error) {
		if n == 1 {
			return res(mp3) // still provisional
		}
		return res(flac, mp3)
	}
	g.start(item, mp3)
	if g.askCount() != 2 {
		t.Fatalf("asks = %d, want 2", g.askCount())
	}
	if want := []time.Duration{kindUpgradeFirstDelay, kindUpgradeGap}; len(g.sleeps) != 2 || g.sleeps[0] != want[0] || g.sleeps[1] != want[1] {
		t.Fatalf("sleeps = %v, want %v", g.sleeps, want)
	}
	if w, found := g.saved(item); found {
		t.Fatalf("lossy winner %q still saved after release", w.ID)
	}
	cands, ok, err := g.r.cachedCandidatesFor(t.Context(), item, nil)
	if err != nil || !ok || len(cands) != 2 || cands[0].ID != "flac" {
		t.Fatalf("candidates after release = %v ok=%v err=%v, want flac first", cands, ok, err)
	}
	// The ask context carries the marks the plan requires.
	ctx := g.ctxs[0]
	if v, _ := ctx.Value(upgradeAskKey{}).(bool); !v {
		t.Error("ask context lacks upgradeAskKey")
	}
	if p := core.IndexerPurpose(ctx); p != core.IndexerPurposeOther {
		t.Errorf("ask purpose = %q, want other", p)
	}
	if c, _ := ctx.Value(resolveCallCapKey{}).(time.Duration); c != kindUpgradeCallCap {
		t.Errorf("ask cap = %v", c)
	}
	if _, has := ctx.Deadline(); !has {
		t.Error("ask context has no deadline")
	}
	if core.SpeculativeIndexerWork(ctx) {
		t.Error("ask must get full search slices, not speculative ones")
	}
}

// Asks stop at the maximum when the lead stays provisional; nothing changes.
func TestUpgradeStopsAtMaxAsks(t *testing.T) {
	g := newUpgradeRig(t)
	item := upItem("a")
	mp3 := upSrc("mp3", true)
	g.saveWinner(item, mp3)
	g.answer = func(int) (kindResolveResult, error) { return res(mp3) }
	g.start(item, mp3)
	if g.askCount() != kindUpgradeMaxAsks {
		t.Fatalf("asks = %d, want %d", g.askCount(), kindUpgradeMaxAsks)
	}
	if len(g.sleeps) != kindUpgradeMaxAsks { // first delay + 3 gaps
		t.Fatalf("sleeps = %v", g.sleeps)
	}
	if w, found := g.saved(item); !found || w.ID != "mp3" {
		t.Fatal("winner changed although no lossless lead was found")
	}
}

// An answer with no provisional source and the same lead ends the loop.
func TestUpgradeSettledAnswerStops(t *testing.T) {
	g := newUpgradeRig(t)
	item := upItem("a")
	g.saveWinner(item, upSrc("mp3", true))
	settled := upSrc("mp3", false)
	g.answer = func(int) (kindResolveResult, error) { return res(settled) }
	g.start(item, upSrc("mp3", true))
	if g.askCount() != 1 {
		t.Fatalf("asks = %d, want 1", g.askCount())
	}
	if w, found := g.saved(item); !found || w.ID != "mp3" {
		t.Fatal("settled answer changed the saved winner")
	}
}

// A pending answer is an ask with no result, never a lead.
func TestUpgradePendingIsNoResult(t *testing.T) {
	g := newUpgradeRig(t)
	item := upItem("a")
	mp3 := upSrc("mp3", true)
	g.saveWinner(item, mp3)
	g.answer = func(n int) (kindResolveResult, error) {
		if n%2 == 1 {
			return kindResolveResult{}, core.PreparingFromPending(1000)
		}
		// A mixed reply: a FLAC-led list plus a request-bound fallback.
		return kindResolveResult{sources: []core.PlayableSource{upSrc("flac", false)}, pendingFallback: func() error { return errors.New("x") }}, nil
	}
	g.start(item, mp3)
	if g.askCount() != kindUpgradeMaxAsks {
		t.Fatalf("asks = %d, want all %d counted", g.askCount(), kindUpgradeMaxAsks)
	}
	if w, found := g.saved(item); !found || w.ID != "mp3" {
		t.Fatal("a pending answer released the winner")
	}
}

// While a press of the plugin resolves, asks are skipped and not counted.
func TestUpgradeSkipsWhilePlayFlightRuns(t *testing.T) {
	g := newUpgradeRig(t)
	item := upItem("a")
	mp3 := upSrc("mp3", true)
	g.saveWinner(item, mp3)
	other := &resolveFlight{done: make(chan struct{}), pluginID: "plugin.other", play: true}
	press := &resolveFlight{done: make(chan struct{}), pluginID: "plugin.up", play: true}
	ask := &resolveFlight{done: make(chan struct{}), pluginID: "plugin.up", play: true, upgrade: true}
	g.r.flightMu.Lock()
	g.r.flights[resolveFlightKey{ref: "o"}] = other
	g.r.flights[resolveFlightKey{ref: "p"}] = press
	g.r.flights[resolveFlightKey{ref: "u"}] = ask
	g.r.flightMu.Unlock()
	g.onWait = func(n int) {
		if n == 3 { // first delay, then two skip waits: the press ends
			close(press.done)
		}
	}
	g.answer = func(int) (kindResolveResult, error) { return res(upSrc("flac", false), mp3) }
	g.start(item, mp3)
	g.mu.Lock()
	sleeps := append([]time.Duration(nil), g.sleeps...)
	g.mu.Unlock()
	if len(sleeps) < 3 || sleeps[1] != kindUpgradeSkipWait || sleeps[2] != kindUpgradeSkipWait {
		t.Fatalf("sleeps = %v, want first delay and two skip waits", sleeps)
	}
	if g.askCount() != 1 {
		t.Fatalf("asks = %d, want 1 after the press ended", g.askCount())
	}
	if g.r.playFlightInFlight("plugin.other") != true || g.r.playFlightInFlight("plugin.none") {
		t.Fatal("playFlightInFlight must be per plugin")
	}
	g.r.flightMu.Lock()
	g.r.flights = map[resolveFlightKey]*resolveFlight{resolveFlightKey{ref: "u"}: ask}
	g.r.flightMu.Unlock()
	if g.r.playFlightInFlight("plugin.up") {
		t.Fatal("an upgrade flight must not count as a press")
	}
}

// The skip gives up after ten minutes in total.
func TestUpgradeGivesUpAfterTotal(t *testing.T) {
	g := newUpgradeRig(t)
	item := upItem("a")
	g.saveWinner(item, upSrc("mp3", true))
	press := &resolveFlight{done: make(chan struct{}), pluginID: "plugin.up", play: true}
	g.r.flightMu.Lock()
	g.r.flights[resolveFlightKey{ref: "p"}] = press
	g.r.flightMu.Unlock()
	g.answer = func(int) (kindResolveResult, error) { t.Error("ask ran during a press"); return res() }
	g.start(item, upSrc("mp3", true))
	if g.askCount() != 0 {
		t.Fatal("ask ran")
	}
	if len(g.sleeps) > int(kindUpgradeTotal/kindUpgradeSkipWait)+2 {
		t.Fatalf("loop slept %d times", len(g.sleeps))
	}
}

// The release waits while a session holds the part, then happens.
func TestUpgradeReleaseWaitsForSession(t *testing.T) {
	g := newUpgradeRig(t)
	item := upItem("a")
	mp3 := upSrc("mp3", true)
	g.saveWinner(item, mp3)
	g.held.Store(true)
	var duringHold int
	g.onWait = func(n int) {
		if n == 1 {
			return // first delay
		}
		if w, found := g.saved(item); found && w.ID == "mp3" {
			duringHold++
		}
		if n == 4 { // session ends after three re-checks
			g.held.Store(false)
		}
	}
	g.answer = func(int) (kindResolveResult, error) { return res(upSrc("flac", false), mp3) }
	g.start(item, mp3)
	if duringHold != 3 {
		t.Fatalf("winner row seen kept %d times while held, want 3", duringHold)
	}
	if _, found := g.saved(item); found {
		t.Fatal("winner not released after the session ended")
	}
	for _, d := range g.sleeps[1:] {
		if d != kindUpgradeReleaseEvery {
			t.Fatalf("re-check pause %v, want %v", d, kindUpgradeReleaseEvery)
		}
	}
}

// A part held for 30 minutes is given up on: nothing is released.
func TestUpgradeReleaseGivesUpWhileHeld(t *testing.T) {
	g := newUpgradeRig(t)
	item := upItem("a")
	mp3 := upSrc("mp3", true)
	g.saveWinner(item, mp3)
	g.held.Store(true)
	g.answer = func(int) (kindResolveResult, error) { return res(upSrc("flac", false), mp3) }
	g.start(item, mp3)
	if w, found := g.saved(item); !found || w.ID != "mp3" {
		t.Fatal("winner released although a session held the part")
	}
	if len(g.sleeps) != 1+int(kindUpgradeReleaseGiveUp/kindUpgradeReleaseEvery) {
		t.Fatalf("sleeps = %d", len(g.sleeps))
	}
}

// A winner saved by another press meanwhile is left alone.
func TestUpgradeChangedWinnerNoRelease(t *testing.T) {
	g := newUpgradeRig(t)
	item := upItem("a")
	mp3 := upSrc("mp3", true)
	g.saveWinner(item, mp3)
	other := upSrc("other", false)
	g.answer = func(int) (kindResolveResult, error) {
		g.saveWinner(item, other)
		return res(upSrc("flac", false), mp3)
	}
	g.start(item, mp3)
	if w, found := g.saved(item); !found || w.ID != "other" {
		t.Fatalf("saved winner = %v found=%v, want the other press's winner", w.ID, found)
	}
	if _, ok, _ := g.r.cachedCandidatesFor(t.Context(), item, nil); ok {
		t.Fatal("candidates were stored although the winner changed")
	}
}

// One loop at a time per plugin; a second item waits, another plugin runs; the
// cooldown holds the same item off until it passes.
func TestUpgradeOneLoopPerPluginAndCooldown(t *testing.T) {
	g := newUpgradeRig(t)
	mp3 := upSrc("mp3", true)
	gate := make(chan struct{})
	entered := make(chan struct{}, 64)
	g.r.upgrader.ask = func(ctx context.Context, _ *KindResolver, job *upgradeJob) (kindResolveResult, error) {
		g.mu.Lock()
		g.asks++
		g.mu.Unlock()
		entered <- struct{}{}
		<-gate
		return res(mp3)
	}
	rec := pluginitems.KindRecord{PluginID: "plugin.up"}
	lib := core.Library{Key: "lib"}
	g.r.upgrader.maybeStart(t.Context(), g.r, rec, lib, upItem("a"), nil, mp3)
	<-entered // loop one is inside its first ask
	g.r.upgrader.maybeStart(t.Context(), g.r, rec, lib, upItem("b"), nil, mp3)
	g.r.upgrader.mu.Lock()
	queuedB := len(g.r.upgrader.queue["plugin.up"])
	g.r.upgrader.mu.Unlock()
	if queuedB != 1 || g.askCount() != 1 {
		t.Fatalf("second item must wait in the queue: queued=%d asks=%d", queuedB, g.askCount())
	}
	g.r.upgrader.maybeStart(t.Context(), g.r, pluginitems.KindRecord{PluginID: "plugin.two"}, lib, upItem("c"), nil, mp3)
	<-entered // another plugin has its own loop
	close(gate)
	g.r.flightWG.Wait()
	n := g.askCount()
	g.r.upgrader.maybeStart(t.Context(), g.r, rec, lib, upItem("a"), nil, mp3)
	g.r.flightWG.Wait()
	if g.askCount() != n {
		t.Fatal("same item restarted inside the cooldown")
	}
	g.advance(kindUpgradeCooldown + time.Second)
	g.r.upgrader.maybeStart(t.Context(), g.r, rec, lib, upItem("a"), nil, mp3)
	g.r.flightWG.Wait()
	if g.askCount() <= n {
		t.Fatal("same item did not restart after the cooldown")
	}
}

func TestUpgradeTrackedMapIsBounded(t *testing.T) {
	g := newUpgradeRig(t)
	g.answer = func(int) (kindResolveResult, error) { return res() }
	now := g.r.upgrader.clock()
	g.r.upgrader.last = map[resolveFlightKey]time.Time{}
	for i := 0; i < kindUpgradeMaxTracked; i++ {
		g.r.upgrader.last[resolveFlightKey{part: i}] = now
	}
	g.start(upItem("new"), upSrc("mp3", true))
	if g.askCount() != 0 || len(g.r.upgrader.last) != kindUpgradeMaxTracked {
		t.Fatal("a full tracking map must refuse new loops")
	}
	g.advance(kindUpgradeCooldown)
	g.start(upItem("new"), upSrc("mp3", true))
	if g.askCount() == 0 {
		t.Fatal("stale entries must be purged to make room")
	}
}

// The loop stops on resolver shutdown without waiting out its delays.
func TestUpgradeStopsOnClose(t *testing.T) {
	items, err := pluginitems.New(t.Context(), store.OpenTest(t), pluginitems.Options{})
	if err != nil {
		t.Fatal(err)
	}
	r := NewKindResolver(KindResolverDeps{Items: items, PluginNZBs: savedWinnerNZBStub{}})
	r.upgrader.ask = func(context.Context, *KindResolver, *upgradeJob) (kindResolveResult, error) {
		t.Error("ask ran after shutdown")
		return kindResolveResult{}, nil
	}
	r.upgrader.maybeStart(t.Context(), r, pluginitems.KindRecord{PluginID: "p"}, core.Library{}, upItem("a"), nil, upSrc("mp3", true))
	done := make(chan struct{})
	go func() { r.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Close did not stop the loop")
	}
	// After shutdown nothing starts.
	r.upgrader.maybeStart(t.Context(), r, pluginitems.KindRecord{PluginID: "q"}, core.Library{}, upItem("b"), nil, upSrc("mp3", true))
}

// A lead that expires while a session holds the part is not stored, but the
// lossy winner and its cached list are dropped so the next press resolves.
func TestUpgradeStaleLeadAfterHoldDropsWinner(t *testing.T) {
	g := newUpgradeRig(t)
	g.r.now = g.r.upgrader.now
	item := upItem("a")
	mp3 := upSrc("mp3", true)
	g.saveWinner(item, mp3)
	g.r.storeCandidates(flightKeyForItem(item.Ref, nil), []core.PlayableSource{mp3})
	g.held.Store(true)
	flac := upSrc("flac", false)
	flac.ExpiresAt = g.r.upgrader.clock().Add(time.Minute).Unix()
	g.answer = func(int) (kindResolveResult, error) { return res(flac, mp3) }
	g.onWait = func(n int) {
		if n == 7 { // 5 s + six 15 s re-checks: the lead is stale
			g.held.Store(false)
		}
	}
	g.start(item, mp3)
	if _, found := g.saved(item); found {
		t.Fatal("lossy winner still saved after a stale release")
	}
	if _, ok, _ := g.r.cachedCandidatesFor(t.Context(), item, nil); ok {
		t.Fatal("lossy candidates still cached after a stale release")
	}
}

// An ask waits, uncounted, until the plugin's pool has two free instances.
func TestUpgradeSkipsWhilePoolBusy(t *testing.T) {
	g := newUpgradeRig(t)
	item := upItem("a")
	mp3 := upSrc("mp3", true)
	g.saveWinner(item, mp3)
	var checks atomic.Int32
	g.r.upgrader.poolFree = func(_ *KindResolver, id string) (int, bool) {
		if id != "plugin.up" {
			t.Errorf("pool asked for %q", id)
		}
		if checks.Add(1) <= 2 {
			return 1, true
		}
		return 2, true
	}
	g.answer = func(int) (kindResolveResult, error) { return res(upSrc("flac", false), mp3) }
	g.start(item, mp3)
	if g.askCount() != 1 || len(g.sleeps) < 3 || g.sleeps[1] != kindUpgradeSkipWait || g.sleeps[2] != kindUpgradeSkipWait {
		t.Fatalf("asks=%d sleeps=%v, want two uncounted skips then one ask", g.askCount(), g.sleeps)
	}
}

// Three provisional winners in a row all get their loops, one at a time, in order.
func TestUpgradeQueueRunsItemsInOrderOneAtATime(t *testing.T) {
	g := newUpgradeRig(t)
	mp3 := upSrc("mp3", true)
	var order []string
	var inFlight, maxInFlight int
	g.r.upgrader.ask = func(ctx context.Context, _ *KindResolver, job *upgradeJob) (kindResolveResult, error) {
		g.mu.Lock()
		inFlight++
		maxInFlight = max(maxInFlight, inFlight)
		order = append(order, job.item.ID)
		g.mu.Unlock()
		defer func() { g.mu.Lock(); inFlight--; g.mu.Unlock() }()
		return res(upSrc("flac-"+job.item.ID, false), mp3)
	}
	rec := pluginitems.KindRecord{PluginID: "plugin.up"}
	lib := core.Library{Key: "lib"}
	gate := make(chan struct{})
	g.r.upgrader.sleep = func(ctx context.Context, d time.Duration) error {
		if d == kindUpgradeFirstDelay {
			<-gate
		}
		return ctx.Err()
	}
	for _, id := range []string{"a", "b", "c"} {
		g.saveWinner(upItem(id), mp3)
		g.r.upgrader.maybeStart(t.Context(), g.r, rec, lib, upItem(id), nil, mp3)
	}
	close(gate)
	g.r.flightWG.Wait()
	if len(order) != 3 || order[0] != "a" || order[1] != "b" || order[2] != "c" || maxInFlight != 1 {
		t.Fatalf("order=%v maxInFlight=%d", order, maxInFlight)
	}
	for _, id := range []string{"a", "b", "c"} {
		if _, found := g.saved(upItem(id)); found {
			t.Errorf("item %s not released", id)
		}
	}
	if len(g.r.upgrader.running) != 0 || len(g.r.upgrader.queue) != 0 {
		t.Fatal("worker slot or queue left behind")
	}
}

// A duplicate enqueue is ignored; the queue holds at most kindUpgradeQueueCap items.
func TestUpgradeQueueDedupAndCap(t *testing.T) {
	g := newUpgradeRig(t)
	mp3 := upSrc("mp3", true)
	gate := make(chan struct{})
	entered := make(chan struct{}, 1)
	g.r.upgrader.ask = func(ctx context.Context, _ *KindResolver, job *upgradeJob) (kindResolveResult, error) {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-gate
		return res()
	}
	rec := pluginitems.KindRecord{PluginID: "plugin.up"}
	lib := core.Library{Key: "lib"}
	g.r.upgrader.maybeStart(t.Context(), g.r, rec, lib, upItem("first"), nil, mp3)
	<-entered
	for i := 0; i < kindUpgradeQueueCap+5; i++ {
		g.r.upgrader.maybeStart(t.Context(), g.r, rec, lib, upItem("q"+string(rune('A'+i))), nil, mp3)
	}
	g.r.upgrader.mu.Lock()
	n := len(g.r.upgrader.queue["plugin.up"])
	// Clear the cooldown so the duplicate check, not the cooldown, is what refuses.
	delete(g.r.upgrader.last, flightKeyForItem(upItem("qA").Ref, nil))
	g.r.upgrader.mu.Unlock()
	if n != kindUpgradeQueueCap {
		t.Fatalf("queue = %d, want cap %d", n, kindUpgradeQueueCap)
	}
	g.r.upgrader.mu.Lock()
	g.r.upgrader.queue["plugin.up"] = g.r.upgrader.queue["plugin.up"][:3]
	g.r.upgrader.mu.Unlock()
	g.r.upgrader.maybeStart(t.Context(), g.r, rec, lib, upItem("qA"), nil, mp3)
	g.r.upgrader.mu.Lock()
	n = len(g.r.upgrader.queue["plugin.up"])
	g.r.upgrader.mu.Unlock()
	if n != 3 {
		t.Fatalf("duplicate enqueue grew the queue to %d", n)
	}
	close(gate)
	g.r.flightWG.Wait()
}

// An item that waited longer than the queue TTL is dropped, not asked.
func TestUpgradeQueueItemExpires(t *testing.T) {
	g := newUpgradeRig(t)
	mp3 := upSrc("mp3", true)
	var asked []string
	var once sync.Once
	g.r.upgrader.ask = func(ctx context.Context, _ *KindResolver, job *upgradeJob) (kindResolveResult, error) {
		g.mu.Lock()
		asked = append(asked, job.item.ID)
		g.mu.Unlock()
		once.Do(func() { g.advance(kindUpgradeQueueTTL + time.Second) }) // the first loop is slow
		return res()
	}
	rec := pluginitems.KindRecord{PluginID: "plugin.up"}
	lib := core.Library{Key: "lib"}
	g.r.upgrader.maybeStart(t.Context(), g.r, rec, lib, upItem("a"), nil, mp3)
	g.r.upgrader.maybeStart(t.Context(), g.r, rec, lib, upItem("b"), nil, mp3)
	g.r.flightWG.Wait()
	if len(asked) != 1 || asked[0] != "a" {
		t.Fatalf("asked %v, want only a (b expired in the queue)", asked)
	}
}
