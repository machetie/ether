package playback

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/lru"
	"github.com/braedonsaunders/ether/internal/releaseparse"
	"github.com/braedonsaunders/ether/internal/releasepolicy"
	"github.com/braedonsaunders/ether/internal/vault"
)

const (
	preResolveTTL = 60 * time.Minute
	// warmMissTTL is how long a warm-up that found no source keeps the
	// same viewer, device and title from warming again. Clients re-request
	// a detail page many times while it is open; each warm-up searches
	// every indexer and may grab NZBs, so a title whose top releases are
	// broken would otherwise walk further down its list on every refresh
	// (#224). Play is unaffected: it always resolves in full.
	warmMissTTL   = 15 * time.Minute
	maxWarmMisses = 1024
	// takeWarmBudget is how long Play waits for an in-flight warm-up
	// before resolving itself. A usenet RAR can sit in probe/prefetch
	// for tens of seconds; a cached debrid remux must not wait behind it.
	takeWarmBudget = 400 * time.Millisecond
	// takeWarmOpeningWait bounds how long a Play that joined a warm-up
	// (play probe or promoted) waits, after the source is published, for
	// usenet to prove the opening. A prefetch that outlasts it is left to
	// finish in the background; Play opens the remembered or a freshly
	// resolved source instead of hanging on it (#779).
	takeWarmOpeningWait = 10 * time.Second
)

// parityRetainWarm is nil in production, so warm-up eviction is unchanged.
// A plexparity build points it at a function that keeps fixture probes, which
// otherwise get dropped once thirty-two warm entries are recorded.
var parityRetainWarm func(identity) bool

func warmRetained(id identity) bool {
	return parityRetainWarm != nil && parityRetainWarm(id)
}

const (
	detailPrefetchBytes  = 2 << 20
	bigWarmPrefetchBytes = 48 << 20
	maxWarmPrefetchBytes = 64 << 20
)

type warmEntry struct {
	nextEpisode   bool
	offset        time.Duration
	windowAt      time.Time
	windowRunning bool
	profileKey    string // profileKey of profileObj
	profileObj    core.QualityProfile
	caps          core.ClientCaps
	done          chan struct{} // probe and resolution are published
	finished      chan struct{} // the warm worker has exited, including optional I/O
	ready         sync.Once
	foreground    chan context.Context
	started       time.Time
	expires       time.Time
	cancelMu      sync.Mutex
	cancel        context.CancelFunc
	aborted       bool
	extrasOwner   context.Context
	extrasCancel  context.CancelFunc
	extrasUntil   time.Time
	openingClaims int
	openingTaken  bool
	runtime       time.Duration // title runtime, for size rules without a probe
	res           *core.Resolution
	sourceReady   bool // mu; a warm source is resolved before its probe completes
	// sourced is closed when sourceReady is first set, so a play-intent
	// wait can tell a source search from a probe of a
	// known source (bounded wait). nil on entries made elsewhere.
	sourced  chan struct{}
	sourceDo sync.Once
	probe    *probeCache
	// originalAudio is set when the warmed profile compares audio with
	// the catalogue language. originalLanguage is the Title.Language
	// that Resolve saw. A later catalogue correction must not reuse it.
	originalAudio    bool
	originalLanguage string
	// opened is closed once the opening is settled: proven, or abandoned
	// when the warm-up ends without proof (openProven false). For
	// debrid/HTTP the probe proves it; for usenet a successful opening
	// prefetch. nil means the entry predates this field and is treated as
	// proven.
	opened     chan struct{}
	openDo     sync.Once
	openProven atomic.Bool
	// detailOnly marks the viewer's last played release, warmed for a
	// detail page's tracks only: it is never prefetched and Play never
	// opens it.
	detailOnly bool
	// headPlanned (mu) is set once the entry's opening bytes are being, or
	// have been, prefetched. A metadata-only or browse entry never sets it,
	// so a next-episode request can tell it still has to warm the head and
	// the tail. wantHead (mu) asks an entry still being resolved to prefetch
	// that many opening bytes when it publishes.
	headPlanned bool
	wantHead    int64
	// playProbe marks a warm-up started directly for explicit play-time
	// metadata probing (foreground playback rules, zero prefetch).
	playProbe bool
	// promoted is closed when a play-intent wait promotes an already
	// in-flight speculative warm-up without tying its lifetime to the
	// metadata request.
	promoted   chan struct{}
	promoteDo  sync.Once
	promotedAt atomic.Bool
}

func (e *warmEntry) markPromoted() {
	if e == nil {
		return
	}
	e.cancelMu.Lock()
	if e.aborted {
		e.cancelMu.Unlock()
		return
	}
	e.promotedAt.Store(true)
	e.cancelMu.Unlock()
	e.promoteDo.Do(func() {
		if e.promoted != nil {
			close(e.promoted)
		}
	})
}

// markSourced records that the warm-up has a source and only its probe
// (or opening) remains.
func (e *warmEntry) markSourced() {
	if e == nil || e.sourced == nil {
		return
	}
	e.sourceDo.Do(func() { close(e.sourced) })
}

func (e *warmEntry) isPromoted() bool {
	return e != nil && e.promotedAt.Load()
}

func (e *warmEntry) markOpeningReady() {
	e.settleOpening(true)
}

// abandonOpening settles an opening the warm-up never proved: the opening
// prefetch failed or its context ended. A waiter must not block on a
// warm-up that is gone (#779).
func (e *warmEntry) abandonOpening() {
	e.settleOpening(false)
}

func (e *warmEntry) settleOpening(proven bool) {
	if e == nil {
		return
	}
	e.openDo.Do(func() {
		e.openProven.Store(proven)
		if e.opened != nil {
			close(e.opened)
		}
	})
}

// openingProven reports, once opened is closed, whether Play may consume
// the entry.
func (e *warmEntry) openingProven() bool {
	return e.opened == nil || e.openProven.Load()
}

func usenetWarm(res *core.Resolution) bool {
	return res != nil && res.Release.Protocol == core.ProtocolUsenet
}

func (e *warmEntry) setCancel(cancel context.CancelFunc) {
	e.cancelMu.Lock()
	e.cancel = cancel
	cancelOpening := e.aborted && !e.openingClaimedLocked()
	e.cancelMu.Unlock()
	if cancelOpening {
		cancel()
	}
}

// openingClaimedLocked reports whether Play has joined or taken the opening.
func (e *warmEntry) openingClaimedLocked() bool {
	return e.isPromoted() || e.openingClaims > 0 || e.openingTaken
}

func (e *warmEntry) claimOpening() bool {
	e.cancelMu.Lock()
	defer e.cancelMu.Unlock()
	if e.aborted {
		return false
	}
	e.openingClaims++
	return true
}

func (e *warmEntry) releaseOpeningClaim() {
	e.cancelMu.Lock()
	e.openingClaims--
	cancelOpening := e.aborted && !e.openingClaimedLocked()
	cancel := e.cancel
	e.cancelMu.Unlock()
	if cancelOpening && cancel != nil {
		cancel()
	}
}

// abort cancels the entry's speculative work. The caller holds Manager.mu.
func (e *warmEntry) abort() {
	e.revokeExtras()
	e.cancelMu.Lock()
	e.aborted = true
	cancelOpening := !e.openingClaimedLocked()
	cancel := e.cancel
	e.cancelMu.Unlock()
	if cancelOpening && cancel != nil {
		cancel()
	}
}

func (e *warmEntry) revokeExtras() {
	if e.extrasCancel != nil {
		e.extrasCancel()
	}
}

type warmViewerDevice struct {
	userID   int64
	clientID string
}

type warmForegroundFocus struct {
	title    core.RatingKey
	admitted time.Time
}

// admitForegroundWarmLocked orders foreground admission against warm
// publication. Repeated reads of the same title leave intentional warm-ups
// for upcoming titles alone. Each device keeps its own warm work.
func (m *Manager) admitForegroundWarmLocked(id identity) {
	if id.clientID == "" {
		return
	}
	if m.warmFocus == nil {
		m.warmFocus = lru.New(lru.Options[warmViewerDevice, warmForegroundFocus]{MaxEntries: 512})
	}
	device := warmViewerDevice{id.userID, id.clientID}
	previous, known := m.warmFocus.Get(device)
	m.warmFocus.Add(device, warmForegroundFocus{title: id.key, admitted: time.Now()})
	for owner, e := range m.warm {
		if owner.userID == id.userID && owner.clientID == id.clientID &&
			(owner.key == id.key || !known || previous.title != id.key) {
			e.revokeExtras()
		}
	}
}

func (m *Manager) beginWarmPlayProbe(id identity) func() {
	m.mu.Lock()
	if m.warmPlayProbes == nil {
		m.warmPlayProbes = make(map[identity]int)
	}
	m.warmPlayProbes[id]++
	m.admitForegroundWarmLocked(id)
	m.mu.Unlock()
	return func() {
		m.mu.Lock()
		if m.warmPlayProbes[id]--; m.warmPlayProbes[id] == 0 {
			delete(m.warmPlayProbes, id)
		}
		m.mu.Unlock()
	}
}

func (m *Manager) removeWarmLocked(id identity) {
	if e := m.warm[id]; e != nil {
		e.abort()
		delete(m.warm, id)
	}
}

func (e *warmEntry) openingAborted() bool {
	e.cancelMu.Lock()
	defer e.cancelMu.Unlock()
	return e.aborted && !e.openingClaimedLocked()
}

func (e *warmEntry) isAborted() bool {
	e.cancelMu.Lock()
	defer e.cancelMu.Unlock()
	return e.aborted
}

type probeCache struct {
	warmReads    *core.WarmReadWindow
	releaseID    string
	info         core.MediaInfo
	points       []IndexPoint
	pointsSource core.KeyframeIndexSource
	// needsAugment marks facts rebuilt from the persisted probe, which
	// strips per-viewer sidecar enrichment: AugmentMedia must run again
	// before the generation is published. Warm in-memory facts were
	// already augmented when they were probed.
	needsAugment bool
	// nzbHash binds persisted facts to the exact NZB payload they were
	// probed from; release ID and file size alone do not prove the
	// opened source is the same media. Empty for in-memory warm facts.
	nzbHash string
}

// Prewarm implements core.Prewarmer: it resolves, opens, probes (including
// the container keyframe index) and pre-buffers a title ahead of Play, so
// the later Prepare for the same user, client and title needs no resolver
// or probe round trip. Request cancellation does not cancel a warm-up;
// manager shutdown always does. It neither reserves a live stream nor
// writes resume/history. False means skipped.
//
// Budgets: two warm-ups in flight server-wide, one per user, thirty detail
// (or six speculative) requests/minute/user. A detail warm-up runs at most 45s,
// prefetches up to 40s of source media (256 MiB cap) and is skipped while
// anything is playing. Trailer/post-play warm-ups may run during playback
// (DuringPlayback), prefetch 48 MiB by default (hard cap 64 MiB) and get 45s.
// Prefetch goes through Engine.Prefetch, which runs at core.PriorityPrefetch
// and yields to live streams.
func (m *Manager) Prewarm(ctx context.Context, user *core.User, key core.RatingKey, caps core.ClientCaps, opts core.PrewarmOptions) bool {
	return m.prewarm(ctx, user, key, caps, opts, opts.MetadataOnly, false)
}

// RevealDetail looks for cached season evidence on a non-burst detail open.
func (m *Manager) RevealDetail(user *core.User, clientID string, key core.RatingKey) {
	if m == nil || m.deps.SeasonRevealer == nil || user == nil || !isTVDetailKey(key) {
		return
	}
	if core.DetailBurst(user.ID, clientID, key) {
		return
	}
	m.deps.SeasonRevealer(key)
}

func isTVDetailKey(key core.RatingKey) bool {
	if !key.Valid() {
		return false
	}
	switch key.Kind() {
	case core.KindShow, core.KindSeason, core.KindEpisode:
		return true
	default:
		return false
	}
}

// ProbeMetadata resolves and probes the detail page's source without creating a
// playback session or prefetching video. Owner cache/warm-up settings and
// admission limits apply. Slow probes finish in the background; the caller
// can render estimated metadata until exact facts become available.
func (m *Manager) ProbeMetadata(ctx context.Context, user *core.User, key core.RatingKey, caps core.ClientCaps) error {
	// A caller deadline bounds only the wait: one already past still
	// schedules the warm-up. Cancellation stops before any work.
	if err := ctx.Err(); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if _, _, ok := m.ResumedTracks(ctx, user, key, caps); ok {
		m.RevealDetail(user, caps.ClientID, key)
		m.scheduleVersionProbes(user, key, caps)
		return nil
	}
	if _, ok := m.WarmProbeInfo(user, caps, key); ok {
		m.RevealDetail(user, caps.ClientID, key)
		m.scheduleVersionProbes(user, key, caps)
		return nil
	}
	if user != nil && core.DetailBurst(user.ID, caps.ClientID, key) {
		return core.ErrPrepareSlow
	}
	if user != nil && m.deps.SeasonRevealer != nil && isTVDetailKey(key) {
		m.deps.SeasonRevealer(key)
	}
	if core.LocalResponse(ctx) {
		if user == nil {
			return core.ErrPrepareSlow
		}
		m.mu.Lock()
		entry := m.findWarmEntryLocked(user, caps, key, m.now())
		ready := entry != nil && (entry.sourceReady || entry.res != nil)
		m.mu.Unlock()
		if !ready {
			// An already stored source may need its first probe after restart.
			// Without such a source the page must not resolve/search to wait.
			point, err := m.resumeFor(ctx, user, key, caps, false)
			if err != nil || point == nil {
				return core.ErrPrepareSlow
			}
		}
	}
	// Viewing the detail page admits one bounded on-demand open, just as
	// playback intent does, while metadata mode still forbids video prefetch.
	m.prewarm(ctx, user, key, caps, core.PrewarmOptions{Reason: core.PrewarmDetail, PlayIntent: true}, true, false)
	if _, ok := m.WaitWarmProbe(ctx, user, caps, key, probeMetadataWait(ctx)); ok {
		return nil
	}
	if err := ctx.Err(); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return core.ErrPrepareSlow
}

// defaultProbeMetadataWait bounds ProbeMetadata when the caller sets no
// deadline of its own.
const defaultProbeMetadataWait = 1500 * time.Millisecond

// maxProbeMetadataWait caps browsing probes even if the caller allows more.
const maxProbeMetadataWait = 4 * time.Second

// maxPlayProbeMetadataWait caps play-intent waits outside a queue deadline.
const maxPlayProbeMetadataWait = maxProbeMetadataWait

// playProbeSearchWait is the shorter source-pick cap for play-intent reads
// outside a queue deadline. The flight can still finish in the background.
const playProbeSearchWait = time.Second

// probeMetadataWait is how long ProbeMetadata holds the caller for the probe.
// A caller that declares a deadline owns the allowance: Plex Android and iOS
// build their subtitle picker from the response being written, so the probe
// gets the whole budget the caller granted. Without a deadline the wait stays
// short. The warm-up itself is never cancelled; a probe that finishes later is
// still adopted by later reads.
func probeMetadataWait(ctx context.Context) time.Duration {
	if dl, ok := ctx.Deadline(); ok {
		return min(time.Until(dl), maxProbeMetadataWait)
	}
	return defaultProbeMetadataWait
}

func playProbeMetadataWait(ctx context.Context) time.Duration {
	if dl, ok := ctx.Deadline(); ok {
		return min(time.Until(dl), maxPlayProbeMetadataWait)
	}
	return maxPlayProbeMetadataWait
}

var _ core.PlayMetadataProber = (*Manager)(nil)

// ProbePlayMetadata joins or starts the shared resolve+probe flight for a
// play-time metadata read (POST /playQueues, pre-play /library/metadata, or
// Plezy's first play). It waits until tracks are ready, the context ends,
// or the applicable play-probe deadline expires.
//
// Unlike browsing ProbeMetadata, this carries explicit play intent:
//   - LocalResponse, speculation/detail-warmup settings, DetailBurst, and a
//     prior speculative warmMiss never short-circuit it.
//   - An already in-flight foreground Prepare is joined without affecting its
//     waiters or cancellation, so metadata reads arriving during playback
//     startup receive the probed streams once Prepare registers the session.
//   - An already in-flight speculative warm-up is promoted and joined; if that
//     speculative attempt finishes without a probe while wait budget remains,
//     one foreground play-intent flight is started in its place.
//   - A flight started here runs under foreground playback resolution rules
//     with zero video prefetch, publishing into m.warm so the following stream
//     request adopts the same resolved source and probe without repeating work.
//   - Caller cancellation or deadline expiry ends only the wait; the shared
//     flight keeps running for the stream request.
func (m *Manager) ProbePlayMetadata(ctx context.Context, user *core.User, key core.RatingKey, caps core.ClientCaps) error {
	if err := ctx.Err(); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if user == nil || caps.ClientID == "" {
		return core.ErrPrepareSlow
	}
	id := identity{userID: user.ID, clientID: caps.ClientID, key: key, surface: m.playbackSurface(string(caps.Protocol))}
	previous, _ := core.NextEpisodePreparation(ctx)
	if previous == 0 {
		defer m.beginWarmPlayProbe(id)()
	}
	if m.hasExactPlayMetadata(ctx, id, user, key, caps) {
		return nil
	}
	budget := playProbeMetadataWait(ctx)
	started := time.Now()
	deadline := started.Add(budget)
	searchDeadline := started.Add(min(budget, playProbeSearchWait))
	if dl, ok := ctx.Deadline(); ok && core.QueuePlayProbe(ctx) {
		if !time.Now().Before(dl) {
			return core.ErrPrepareSlow
		}
		deadline, searchDeadline = dl, dl
	}

	for attempt := 0; attempt < 2; attempt++ {
		now := m.now()
		m.mu.Lock()
		if m.closed {
			m.mu.Unlock()
			return core.ErrPrepareSlow
		}
		if pf := m.activeFlightLocked(id); pf != nil {
			m.mu.Unlock()
			return m.waitActivePrepare(ctx, pf, searchDeadline, deadline, id, user, key, caps)
		}
		e := m.warm[id]
		if e != nil && !now.Before(e.expires) {
			m.removeWarmLocked(id)
			e = nil
		}
		if e == nil && previous == 0 {
			_, e = m.compatibleWarmLocked(id, m.selectProfile(caps, user, key), caps, now, true)
		}
		var inFlight bool
		var wasSpeculative bool
		if e != nil {
			select {
			case <-e.done:
				if !e.hasExactProbe() {
					if m.warm[id] == e {
						m.removeWarmLocked(id)
					}
					e = nil
				}
			default:
				inFlight = true
				wasSpeculative = !e.playProbe || e.nextEpisode
				if wasSpeculative && previous == 0 && m.warm[id] == e {
					e.markPromoted()
				}
			}
		}
		m.mu.Unlock()

		if e != nil && !inFlight {
			if m.hasExactPlayMetadata(ctx, id, user, key, caps) {
				return nil
			}
			return core.ErrPrepareSlow
		}

		if !inFlight {
			m.prewarm(ctx, user, key, caps, core.PrewarmOptions{Reason: core.PrewarmDetail, PlayIntent: true}, true, true)
			now = m.now()
			m.mu.Lock()
			e = m.warm[id]
			if e != nil && !now.Before(e.expires) {
				e = nil
			}
			var pf *flight
			if e == nil {
				pf = m.activeFlightLocked(id)
			} else {
				wasSpeculative = !e.playProbe || e.nextEpisode
				if wasSpeculative && previous == 0 {
					e.markPromoted()
				}
			}
			m.mu.Unlock()
			if e == nil {
				if pf != nil {
					return m.waitActivePrepare(ctx, pf, searchDeadline, deadline, id, user, key, caps)
				}
				if m.hasExactPlayMetadata(ctx, id, user, key, caps) {
					return nil
				}
				return core.ErrPrepareSlow
			}
		}

		sourceDeadline := searchDeadline
		if limit := started.Add(playProbeSearchWait); wasSpeculative && limit.Before(sourceDeadline) {
			// A queue can wait for probed tracks once there is a source.
			// Give a catalogue search the normal pre-source budget so the
			// player's decision request can start foreground resolution.
			sourceDeadline = limit
		}
		if err := waitPlayProbe(ctx, e.done, e.sourced, sourceDeadline, deadline); err != nil {
			if errors.Is(err, core.ErrPrepareSlow) && m.hasExactPlayMetadata(ctx, id, user, key, caps) {
				return nil
			}
			return err
		}

		if m.hasExactPlayMetadata(ctx, id, user, key, caps) {
			return nil
		}
		m.mu.Lock()
		pf := m.activeFlightLocked(id)
		m.mu.Unlock()
		if pf != nil {
			return m.waitActivePrepare(ctx, pf, searchDeadline, deadline, id, user, key, caps)
		}
		if !wasSpeculative {
			return core.ErrPrepareSlow
		}
	}
	return core.ErrPrepareSlow
}

// HasActivePrepare reports whether a foreground Prepare flight is currently
// running for this viewer, client, title, and surface.
func (m *Manager) HasActivePrepare(user *core.User, key core.RatingKey, caps core.ClientCaps) bool {
	if user == nil || caps.ClientID == "" {
		return false
	}
	id := identity{userID: user.ID, clientID: caps.ClientID, key: key, surface: m.playbackSurface(string(caps.Protocol))}
	m.mu.Lock()
	defer m.mu.Unlock()
	return !m.closed && m.activeFlightLocked(id) != nil
}

// waitActivePrepare joins a foreground Prepare. Prepare does not report
// when its search ends, so outside a queue deadline the wait is the search
// bound unless this viewer's warm entry already holds the source.
func (m *Manager) waitActivePrepare(ctx context.Context, pf *flight, searchDeadline, deadline time.Time, id identity, user *core.User, key core.RatingKey, caps core.ClientCaps) error {
	m.mu.Lock()
	e := m.warm[id]
	sourced := e != nil && (e.sourceReady || e.res != nil)
	m.mu.Unlock()
	if !sourced && searchDeadline.Before(deadline) {
		deadline = searchDeadline
	}
	if err := waitFlightDone(ctx, pf.done, deadline); err != nil {
		if errors.Is(err, core.ErrPrepareSlow) && m.hasExactPlayMetadata(ctx, id, user, key, caps) {
			return nil
		}
		return err
	}
	if m.hasExactPlayMetadata(ctx, id, user, key, caps) {
		return nil
	}
	return core.ErrPrepareSlow
}

func (m *Manager) hasExactPlayMetadata(ctx context.Context, id identity, user *core.User, key core.RatingKey, caps core.ClientCaps) bool {
	m.mu.Lock()
	s := m.byIdent[id]
	m.mu.Unlock()
	if s != nil {
		if ps := s.snapshot(m.now()); ps != nil && !ps.Info.Estimated && len(ps.Info.Streams) > 0 {
			return true
		}
	}
	if _, _, ok := m.ResumedTracks(ctx, user, key, caps); ok {
		return true
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	e := m.findWarmEntryLocked(user, caps, key, m.now())
	if e == nil || !e.hasExactProbe() {
		return false
	}
	if previous, _ := core.NextEpisodePreparation(ctx); previous == 0 && m.warm[id] == e {
		e.markPromoted()
	}
	return true
}

// waitPlayProbe waits for a play-intent warm-up: only until searchDeadline
// while its source is still being searched, then until deadline for the
// probe of the source it found.
func waitPlayProbe(ctx context.Context, done, sourced <-chan struct{}, searchDeadline, deadline time.Time) error {
	if deadline.Before(searchDeadline) {
		searchDeadline = deadline
	}
	if sourced == nil {
		return waitFlightDone(ctx, done, searchDeadline)
	}
	select {
	case <-sourced:
		return waitFlightDone(ctx, done, deadline)
	default:
	}
	timer := time.NewTimer(time.Until(searchDeadline))
	defer timer.Stop()
	select {
	case <-done:
		return nil
	case <-sourced:
		return waitFlightDone(ctx, done, deadline)
	case <-ctx.Done():
		if err := ctx.Err(); err != nil && !errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		return core.ErrPrepareSlow
	case <-timer.C:
		return core.ErrPrepareSlow
	}
}

func waitFlightDone(ctx context.Context, done <-chan struct{}, deadline time.Time) error {
	select {
	case <-done:
		return nil
	default:
	}
	wait := time.Until(deadline)
	if wait <= 0 {
		return core.ErrPrepareSlow
	}
	timer := time.NewTimer(wait)
	select {
	case <-done:
		timer.Stop()
		return nil
	case <-ctx.Done():
		timer.Stop()
		if err := ctx.Err(); err != nil && !errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		return core.ErrPrepareSlow
	case <-timer.C:
		return core.ErrPrepareSlow
	}
}

func (m *Manager) prewarm(requestCtx context.Context, user *core.User, key core.RatingKey, caps core.ClientCaps, opts core.PrewarmOptions, metadata, playProbe bool) bool {
	requested := time.Now()
	if key.IsPluginKey() {
		return false
	}
	// A synchronous metadata probe respects LocalResponse. An explicitly
	// scheduled detail probe can resolve in the background for a later read.
	cachedMetadata := metadata && !playProbe && !opts.MetadataOnly && core.LocalResponse(requestCtx)
	if user == nil || caps.ClientID == "" || (!playProbe && !opts.MetadataOnly && caps.Product == "") {
		return false
	}
	reason := opts.Reason
	if reason != core.PrewarmTrailer && reason != core.PrewarmPostPlay && reason != core.PrewarmBrowse && reason != core.PrewarmNextEpisode {
		reason = core.PrewarmDetail
	}
	if !playProbe && reason == core.PrewarmDetail && !opts.DuringPlayback {
		if core.DetailBurst(user.ID, caps.ClientID, key) {
			return false
		}
		if m.deps.SeasonRevealer != nil && isTVDetailKey(key) {
			m.deps.SeasonRevealer(key)
		}
	}
	cfg := m.config().Cache
	if !playProbe && (cfg.DisableSpeculation || cfg.Mode == "off" || (cfg.SpeculativeWarming == "off" && reason != core.PrewarmNextEpisode && !metadata) || (reason == core.PrewarmDetail && cfg.DetailWarmup == "off")) {
		return false
	}
	automaticReserve := reason == core.PrewarmDetail && opts.PrefetchBytes <= 0 && cfg.DetailBytes <= 0
	prefetchBytes := opts.PrefetchBytes
	if reason == core.PrewarmDetail && cfg.DetailBytes > 0 {
		prefetchBytes = cfg.DetailBytes
	}
	if prefetchBytes <= 0 {
		switch reason {
		case core.PrewarmDetail:
			prefetchBytes = detailPrefetchBytes
		case core.PrewarmBrowse:
			// Resolve + open the cached/debrid link. Do not pull opening
			// bytes from a browse row — that is the expensive part.
			prefetchBytes = 0
		default:
			prefetchBytes = bigWarmPrefetchBytes
		}
	}
	if metadata {
		prefetchBytes = 0
	}
	if prefetchBytes > maxWarmPrefetchBytes {
		prefetchBytes = maxWarmPrefetchBytes
	}
	timeout := 45 * time.Second
	id := identity{userID: user.ID, clientID: caps.ClientID, key: key, surface: m.playbackSurface(string(caps.Protocol))}
	now := m.now()
	m.mu.Lock()
	if m.closed || m.byIdent[id] != nil || m.hasFlightLocked(id) {
		m.mu.Unlock()
		return false
	}
	previous, _ := core.NextEpisodePreparation(requestCtx)
	if playProbe && previous == 0 {
		m.admitForegroundWarmLocked(id)
	} else if !playProbe {
		if m.warmFocus != nil {
			if focus, ok := m.warmFocus.Get(warmViewerDevice{id.userID, id.clientID}); ok &&
				requested.Before(focus.admitted) && (focus.title == id.key || !opts.DuringPlayback) {
				m.mu.Unlock()
				return false
			}
		}
		for fk, f := range m.flights {
			owner := fk.id
			if f.warmForeground && owner.userID == id.userID && owner.clientID == id.clientID &&
				(owner.key == id.key || !opts.DuringPlayback) {
				m.mu.Unlock()
				return false
			}
		}
		for owner := range m.warmPlayProbes {
			if owner.userID == id.userID && owner.clientID == id.clientID &&
				(owner.key == id.key || !opts.DuringPlayback) {
				m.mu.Unlock()
				return false
			}
		}
		for owner, session := range m.byIdent {
			if !session.warmForeground || owner.userID != id.userID || owner.clientID != id.clientID {
				continue
			}
			session.mu.Lock()
			active := session.stopAt.IsZero() && session.viewerState != "paused" && session.viewerState != "stopped"
			session.mu.Unlock()
			if active && (owner.key == id.key || !opts.DuringPlayback) {
				m.mu.Unlock()
				return false
			}
		}
		for owner, e := range m.warm {
			if (e.playProbe || e.isPromoted()) && owner.userID == id.userID && owner.clientID == id.clientID &&
				owner.key != id.key && !opts.DuringPlayback {
				select {
				case <-e.done:
				default:
					m.mu.Unlock()
					return false
				}
			}
		}
	}
	for ident, e := range m.warm {
		if !now.Before(e.expires) && !warmRetained(ident) {
			m.removeWarmLocked(ident)
		}
	}
	existing := m.warm[id]
	if existing != nil && reason == core.PrewarmNextEpisode && !metadata && !playProbe && !existing.headPlanned {
		// A detail or metadata warm-up of this episode kept the probe but
		// pulled no opening bytes, so the copy that plays would start cold.
		// Warm its head (and, through Prefetch, its tail) instead of calling
		// the preparation done.
		switch {
		case existing.res == nil:
			existing.wantHead, existing.headPlanned = prefetchBytes, true
			m.mu.Unlock()
			return true
		case existing.detailOnly:
			// Play discards this entry, so warming it would not help.
			delete(m.warm, id)
			existing.abort()
			existing = nil
		default:
			existing.headPlanned = true
			head := existing
			res, probe := *head.res, head.probe
			m.wg.Add(1)
			m.mu.Unlock()
			go m.warmEntryHead(id, head, user, key, caps, res, probe, prefetchBytes, opts.StartOffset)
			return true
		}
	}
	if existing != nil {
		accepted := m.scheduleChannelWindowLocked(existing, opts.StartOffset)
		m.mu.Unlock()
		if reason == core.PrewarmDetail && !opts.DuringPlayback {
			m.scheduleVersionProbes(user, key, caps)
			if !playProbe && !cachedMetadata {
				m.scheduleVersionPrechecks(user, key, caps, "", core.Release{}, detailVersionPrechecks)
			}
		}
		return accepted
	}
	if playProbe {
		delete(m.warmMisses, id)
	} else if at, ok := m.warmMisses[id]; ok {
		if now.Sub(at) < warmMissTTL {
			m.mu.Unlock()
			return false
		}
		delete(m.warmMisses, id)
	}
	active := 0
	for ident, e := range m.warm {
		select {
		case <-e.done:
			continue
		default:
		}
		if reason == core.PrewarmDetail && ident.userID == user.ID && ident.clientID == caps.ClientID && ident.key != key && (playProbe || now.Sub(e.started) >= 2*time.Second) {
			m.removeWarmLocked(ident)
			continue
		}
		active++
		if !playProbe && ident.userID == user.ID {
			m.mu.Unlock()
			return false
		}
	}
	if !playProbe && active >= 2 {
		m.mu.Unlock()
		return false
	}
	if len(m.warm) >= 128 {
		var oldest identity
		var expiry time.Time
		for ident, e := range m.warm {
			if warmRetained(ident) {
				continue
			}
			select {
			case <-e.done:
				if expiry.IsZero() || e.expires.Before(expiry) {
					oldest, expiry = ident, e.expires
				}
			default:
			}
		}
		if expiry.IsZero() {
			m.mu.Unlock()
			return false
		}
		m.removeWarmLocked(oldest)
	}
	// Active playback takes priority over speculation, unless the caller
	// is warming the next thing while the viewer watches (a trailer or
	// the end of a film). A detail warm (a viewer opened a title page) is
	// small and the clearest sign of the next play, so only that viewer's
	// own playback holds it back; other viewers watching do not.
	busy := !metadata && !opts.DuringPlayback
	if busy && reason == core.PrewarmDetail {
		busy = m.userPlaybackActiveLocked(user.ID)
	} else if busy {
		busy = m.hasActivePlaybackLocked()
	}
	if busy {
		m.mu.Unlock()
		return false
	}
	if !playProbe {
		budgetReason := "speculative"
		rateLimit := 6
		if reason == core.PrewarmNextEpisode {
			budgetReason = core.PrewarmNextEpisode
		}
		if reason == core.PrewarmDetail {
			budgetReason = core.PrewarmDetail
			rateLimit = 30
		}
		bk := warmBudgetKey{userID: user.ID, reason: budgetReason}
		requests := m.warmRequests[bk]
		recent := requests[:0]
		for _, at := range requests {
			if now.Sub(at) < time.Minute {
				recent = append(recent, at)
			}
		}
		if len(recent) >= rateLimit {
			m.mu.Unlock()
			return false
		}
		m.warmRequests[bk] = append(recent, now)
	}
	profileObj := m.selectProfile(caps, user, key)
	var fg chan context.Context
	var promoted chan struct{}
	if !playProbe {
		fg = make(chan context.Context, 1)
		promoted = make(chan struct{})
	}
	e := &warmEntry{nextEpisode: previous != 0, offset: opts.StartOffset, profileKey: profileKey(profileObj), profileObj: profileObj, caps: caps, done: make(chan struct{}), finished: make(chan struct{}), opened: make(chan struct{}), sourced: make(chan struct{}), foreground: fg, playProbe: playProbe, promoted: promoted, headPlanned: prefetchBytes > 0, started: now, expires: now.Add(preResolveTTL)}
	wallStarted := time.Now()
	e.extrasOwner, e.extrasCancel = context.WithCancel(core.WithWarmExtras(core.WithUnattendedSearch(m.ctx)))
	e.extrasUntil = wallStarted.Add(timeout)
	if playProbe && previous == 0 {
		e.revokeExtras()
	}
	m.warm[id] = e
	u := *user
	m.wg.Add(1)
	m.mu.Unlock()
	go func() {
		defer m.wg.Done()
		defer close(e.finished)
		defer func() {
			m.mu.Lock()
			if e.res == nil && m.warm[id] == e {
				m.removeWarmLocked(id)
				// A warm-up superseded by another title was removed above
				// and is not a miss; neither is one cut short by shutdown.
				if m.ctx.Err() == nil && !playProbe {
					m.recordWarmMissLocked(id)
				}
			}
			m.mu.Unlock()
			e.ready.Do(func() { close(e.done) })
			// Every exit settles the opening. An unproven one is never
			// consumed by Play, but nobody waits on it either.
			e.abandonOpening()
		}()
		var ctx context.Context
		var cancel context.CancelFunc
		if playProbe {
			// Explicit play intent (e.g. Plezy's play-time metadata re-ask):
			// resolve under foreground playback rules so the immediately
			// following stream request adopts the same source and probe.
			ctx, cancel = context.WithDeadline(core.WithIndexerPurpose(m.ctx, core.IndexerPurposePlayback), e.extrasUntil)
		} else {
			ctx, cancel = warmPreparationContextWithPromote(core.WithIndexerPurpose(m.ctx, core.IndexerPurposeWarmup), max(0, time.Until(e.extrasUntil)), e.foreground, e.promoted)
			if reason == core.PrewarmDetail || reason == core.PrewarmBrowse {
				ctx = core.WithCachedIndexerSearch(ctx)
			}
			if reason == core.PrewarmNextEpisode && cfg.PrefetchNextEpisode {
				ctx = core.WithSpeculativeGrabs(ctx)
			}
		}
		if e.nextEpisode {
			probeCtx := ctx
			isSuccessor := sync.OnceValue(func() bool {
				if !playProbe {
					return true // The timeline prefetcher already looked up the successor.
				}
				next, err := m.deps.Catalog.NextEpisode(probeCtx, previous)
				return err == nil && next != nil && next.Key == key
			})
			ctx = core.WithNextEpisodePreparation(ctx, previous, func() bool {
				cache := m.config().Cache
				if cache.DisableSpeculation || cache.Mode == "off" || !cache.PrefetchNextEpisode {
					return false
				}
				ps, ok := m.SessionForSurface(string(caps.Protocol), u.ID, caps.ClientID, previous, "", false)
				return ok && m.SessionLiveness(ps.ID) == core.SessionLivenessPlaying && isSuccessor()
			})
		}
		e.setCancel(cancel)
		defer cancel()
		if ctx.Err() != nil || e.openingAborted() {
			return
		}
		if !playProbe && (opts.PlayIntent || reason == core.PrewarmPostPlay || reason == core.PrewarmNextEpisode) {
			hold := time.Duration(0)
			if reason == core.PrewarmDetail {
				hold = onDemandWarmHold
			}
			ctx = core.WithOnDemandWarm(ctx, m.onDemandWarmAdmit(ctx, id, e, wallStarted, hold))
		}
		var title *core.Title
		var err error
		if cachedMetadata {
			cached, ok := m.deps.Catalog.(interface {
				CachedGet(context.Context, core.RatingKey) (*core.Title, error)
			})
			if !ok {
				return
			}
			title, err = cached.CachedGet(ctx, key)
		} else {
			title, err = m.deps.Catalog.Get(ctx, key)
		}
		if err != nil || title == nil || (title.IsFutureRelease(m.now()) && !m.HasPlaybackPin(key)) || title.Type == core.TypeShow || title.Type == core.TypeSeason {
			return
		}
		if reason == core.PrewarmDetail && !opts.DuringPlayback {
			defer func() {
				if e.extrasOwner.Err() == nil && time.Now().Before(e.extrasUntil) {
					m.scheduleVersionProbes(&u, key, caps)
				}
			}()
			if !playProbe && !cachedMetadata && e.extrasOwner.Err() == nil {
				// The page's filled version slots get their source check
				// now, beside Auto's warm-up; a picked slot's Play reuses it.
				m.scheduleVersionPrechecks(&u, key, caps, "", core.Release{}, detailVersionPrechecks)
			}
		}
		// Warming must not override the source that actually survived the
		// previous playback with the original, slower top-ranked release.
		if ctx.Err() != nil || e.openingAborted() {
			return
		}
		profile := e.profileObj
		res := m.resumeResolution(ctx, u.ID, key, profile, caps, strings.TrimSpace(title.Language))
		if releasepolicy.UsesOriginalAudio(profile.ReleaseRules) {
			e.originalAudio = true
			e.originalLanguage = strings.TrimSpace(title.Language)
		}
		u = m.effectiveResolveUser(ctx, u)
		session := newSession(randomID(16), id, &u, caps, title, e.profileKey, m.now())
		session.profileAudioLanguage = m.profileAudioLanguage(profile, title)
		session.threeDMode = profile.ThreeDMode
		defer session.stopCancel()
		defer session.sources.seal()
		fromResume := false
		detailOnly := false
		// Warm an eligible preference before reusing a different resume release.
		if res != nil && m.rememberedReleaseMatchesTitle(ctx, res.Release, title) && payloadMatchesTitle(res.NZB, title) &&
			m.ownerPinAllows(session, res.Release.ID) && m.preferenceAllows(session, res.Release.ID, nil) {
			fromResume = true
			if reason == core.PrewarmDetail && !cachedMetadata {
				// Reusing the remembered source skips Resolve/search. Recover only
				// the picker candidates, without delaying or changing that source.
				if refill, ok := m.deps.Resolver.(core.WarmupSearchCacheRefiller); ok && e.extrasOwner.Err() == nil {
					refill.RefillWarmupSearchCache(title)
				}
			}
		} else {
			res = nil
			if cachedMetadata {
				return
			}
		}
		maxAttempts := m.opts.MaxAttempts
		if maxAttempts <= 0 {
			maxAttempts = 4
		}
		if cachedMetadata {
			maxAttempts = 1
		}
		var (
			tried              []string
			audioRejected      []core.Release
			alternates         []core.Release
			unknownAudioProbes int
			fallbackGen        *generation
			fallbackRes        *core.Resolution
			fallbackBurned     bool
			chosenGen          *generation
			chosenRes          *core.Resolution
			lastRel            core.Release
			lastErr            error
		)
		rt := newRuntimeTracker(func(g *generation, res *core.Resolution) bool {
			info := g.infoSnapshot()
			if m.knownHardSubbed(ctx, g) && m.hardSubtitleBlocked(ctx, res.Release) {
				return false
			}
			if probedRequiredAudioRejection(profile, title, res.Release, info, false) != "" {
				return false
			}
			if caps.BroadcastBitrateKbps > 0 {
				file := res.Release
				file.Size, file.Info.FullSeason = info.Size, false
				if video := info.Video(); video != nil && video.Height > file.Info.Height {
					file.Info.Height = video.Height
				}
				if !m.channelSourceAllowed(session, file) {
					return false
				}
			}
			return true
		})
		defer rt.close(m)
		defer func() {
			if fallbackGen != nil {
				m.dropGeneration(fallbackGen)
			}
		}()
		fallbackInfo := func(size int64) core.MediaInfo {
			info := EstimateInfo(title, caps, profile)
			info.Size = size
			return info
		}
		for attempt := 0; attempt < maxAttempts; attempt++ {
			if ctx.Err() != nil || e.openingAborted() {
				return
			}
			if res == nil {
				fromResume = false
				if len(tried) == 0 {
					res, err = m.deps.Resolver.Resolve(ctx, core.ResolveRequest{Title: title, Client: caps, User: &u})
					if (err != nil || res == nil) && reason == core.PrewarmDetail && caps.BroadcastBitrateKbps == 0 {
						// A detail page for a title the viewer played keeps that
						// file's stored tracks while no search can answer. The
						// entry serves the page only; Play selects its own source.
						if last := m.lastPlayedResolution(ctx, u.ID, title, profile, caps); last != nil {
							res, err, detailOnly = last, nil, true
						}
					}
				} else if playProbe {
					res, err = m.nextResolutionTracking(ctx, session, &tried, audioRejected, alternates, searchAllAlternates)
				} else {
					res, err = m.nextWarmResolution(ctx, session, &tried, audioRejected, alternates)
				}
				if err != nil || res == nil {
					// Keep lastErr paired with lastRel so replacement can reject
					// the failed source when no cached alternate is available.
					break
				}
				if id := res.PreferenceFailed; id != "" && !slices.Contains(tried, id) {
					tried = append(tried, id) // the warm-up does not return to a failed preference
				}
			}
			m.mu.Lock()
			e.sourceReady = true
			m.mu.Unlock()
			e.markSourced()
			if len(res.NZB) > 0 {
				res.Release.SourceHash = fmt.Sprintf("%x", sha256.Sum256(res.NZB))
			}
			pinned := m.ownerChoiceCovers(session, res.Release.ID)
			if !pinned && !cachedMetadata && !detailOnly {
				if m.titleReleaseRejected(ctx, key, res.Release) || audioExcluded(audioRejected, res.Release) {
					tried = append(tried, res.Release.ID)
					if len(res.Alternates) > 0 {
						alternates = res.Alternates
					}
					res = nil
					continue
				}
				if m.releaseNamesakeRejected(ctx, session, res.Release) {
					m.markBad(res.Release.ID, "release names the other title")
					tried = append(tried, res.Release.ID)
					if len(res.Alternates) > 0 {
						alternates = res.Alternates
					}
					res = nil
					continue
				}
			}
			needsAudioProbe := false
			if !cachedMetadata && !detailOnly && !pinned {
				if langs, unverified := candidateNeedsAudioVerification(profile, title, res.Release); unverified {
					if unknownAudioProbes >= maxUnknownAudioProbes {
						lastRel, lastErr = res.Release, fmt.Errorf("audio is not in the profile's language (%s)", langs[0])
						tried = append(tried, res.Release.ID)
						if len(res.Alternates) > 0 {
							alternates = res.Alternates
						}
						res = nil
						continue
					}
					unknownAudioProbes++
					needsAudioProbe = true
				}
			}
			openCtx := core.WithCatalogViewer(ctx, &u)
			if pinned {
				openCtx = core.WithOwnerPinnedRelease(openCtx, res.Release.ID)
			}
			if ctx.Err() != nil || e.openingAborted() {
				return
			}
			src, finish, err := m.openSource(openCtx, session.sources, res)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				lastRel, lastErr = res.Release, err
				if pinned && res.PreferenceUsed == "" {
					lastErr = pinnedOpenError(res.Release, err)
					break
				}
				if fromResume && reason == core.PrewarmNextEpisode && permanentSourceFailure(err) && !e.isAborted() {
					_ = m.ReplaceWarmSource(ctx, &u, key, caps, res.Release, opts.StartOffset, title.Runtime, err)
					return
				}
				if cachedMetadata || detailOnly {
					break
				}
				tried = append(tried, res.Release.ID)
				if len(res.Alternates) > 0 {
					alternates = res.Alternates
				}
				res = nil
				continue
			}
			m.noteWarmCause(res, src, reason, cacheTitle(*title))
			probeCtx := withDeferredGenerationFills(ctx)
			if !cachedMetadata && !detailOnly {
				probeCtx = withRuntimeTracker(probeCtx, rt)
			}
			generation, err := m.probeGeneration(probeCtx, session, res, src, finish, fallbackInfo, m.persistedProbe(ctx, u.ID, key, res.Release.ID, res.NZB))
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				lastRel, lastErr = res.Release, err
				if pinned && res.PreferenceUsed == "" {
					lastErr = pinnedOpenError(res.Release, err)
					break
				}
				if fromResume && reason == core.PrewarmNextEpisode && permanentSourceFailure(err) && !e.isAborted() {
					_ = m.ReplaceWarmSource(ctx, &u, key, caps, res.Release, opts.StartOffset, title.Runtime, err)
					return
				}
				if cachedMetadata || detailOnly {
					break
				}
				tried = append(tried, res.Release.ID)
				if len(res.Alternates) > 0 {
					alternates = res.Alternates
				}
				res = nil
				continue
			}
			res = generation.res
			m.RecordReleaseProbe(ctx, res.Release, res.NZB, generation.infoSnapshot())
			burned := !pinned && !cachedMetadata && !detailOnly && m.knownHardSubbed(ctx, generation)
			if burned && m.hardSubtitleBlocked(ctx, res.Release) {
				m.dropGeneration(generation)
				tried = append(tried, res.Release.ID)
				if len(res.Alternates) > 0 {
					alternates = res.Alternates
				}
				res = nil
				continue
			}
			info := generation.infoSnapshot()
			if reqReason := probedRequiredAudioRejection(profile, title, res.Release, info, fromResume); !pinned && reqReason != "" {
				m.noteSelectionProbe(key, res, info)
				m.log.Debug("prewarm skipped: required audio absent", "key", key, "release", res.Release.Name, "reason", reqReason)
				if (e.nextEpisode || playProbe) && !info.Estimated {
					chosenGen, chosenRes = generation, res
					break
				}
				m.dropGeneration(generation)
				lastRel, lastErr = res.Release, errors.New(reqReason)
				if cachedMetadata || detailOnly || e.nextEpisode || playProbe {
					break
				}
				if needsAudioProbe && unknownAudioProbes < maxUnknownAudioProbes {
					attempt--
				}
				tried = append(tried, res.Release.ID)
				audioRejected = append(audioRejected, res.Release)
				if len(res.Alternates) > 0 {
					alternates = res.Alternates
				}
				res = nil
				continue
			}
			if !pinned && !cachedMetadata && !detailOnly && !fromResume {
				audioOK := m.probedAudioAcceptable(session, profile, info)
				if burned || !audioOK {
					skipReason := "probed release lacks viewer audio language"
					if burned {
						skipReason = "burned-in subtitles detected"
					} else {
						m.noteSelectionProbe(key, res, info)
					}
					m.log.Debug("prewarm trying next candidate", "key", key, "release", res.Release.Name, "reason", skipReason)
					if fallbackGen == nil || (fallbackBurned && !burned) {
						if fallbackGen != nil {
							m.dropGeneration(fallbackGen)
						}
						fallbackGen, fallbackRes, fallbackBurned = generation, res, burned
						if !audioOK && (e.nextEpisode || playProbe) {
							break
						}
					} else {
						m.dropGeneration(generation)
					}
					tried = append(tried, res.Release.ID)
					if !audioOK {
						audioRejected = append(audioRejected, res.Release)
					}
					if len(res.Alternates) > 0 {
						alternates = res.Alternates
					}
					res = nil
					continue
				}
			}
			if !pinned && caps.BroadcastBitrateKbps > 0 {
				file := res.Release
				file.Size, file.Info.FullSeason = generation.src.Size(), false
				if video := generation.infoSnapshot().Video(); video != nil && video.Height > file.Info.Height {
					file.Info.Height = video.Height
				}
				if !m.channelSourceAllowed(session, file) {
					m.dropGeneration(generation)
					if cachedMetadata || detailOnly {
						break
					}
					tried = append(tried, res.Release.ID)
					if len(res.Alternates) > 0 {
						alternates = res.Alternates
					}
					res = nil
					continue
				}
			}
			chosenGen, chosenRes = generation, res
			break
		}
		if chosenGen == nil && fallbackGen != nil {
			chosenGen, chosenRes = fallbackGen, fallbackRes
			fallbackGen = nil
		}
		if chosenGen == nil && !cachedMetadata && !detailOnly && ctx.Err() == nil {
			if g, fRes, med, disagree, ok := rt.takeFallback(); ok {
				m.recordConsensusRuntime(m.ctx, title, med)
				for _, r := range disagree {
					if err := m.RejectRelease(m.ctx, title.Key, r); err != nil {
						m.log.Debug("persist runtime rejection failed", "key", title.Key, "release", r.ID, "err", err)
					}
					m.rememberOpenFailure(session, r, core.ErrReleaseRejected)
				}
				m.log.Info("probed runtime consensus overrides catalogue runtime",
					"key", key, "release", fRes.Release.Name, "consensus", med, "catalogue", title.Runtime, "fallback", true)
				chosenGen, chosenRes = g, fRes
			}
		}
		if ctx.Err() == nil {
			rt.commitPendingRejections(m.ctx, m, session)
		}
		if chosenGen == nil {
			if reason == core.PrewarmNextEpisode && lastRel.ID != "" && lastErr != nil && !e.isAborted() {
				replaceCtx, cancel := context.WithDeadline(e.extrasOwner, e.extrasUntil)
				_ = m.ReplaceWarmSource(replaceCtx, &u, key, caps, lastRel, opts.StartOffset, title.Runtime, lastErr)
				cancel()
			}
			return
		}
		generation, res := chosenGen, chosenRes
		defer m.dropGeneration(generation)
		fillCtx, cancelFills := context.WithDeadline(e.extrasOwner, e.extrasUntil)
		defer cancelFills()
		if !opts.MetadataOnly && ctx.Err() == nil && fillCtx.Err() == nil {
			m.startGenerationFills(fillCtx, generation)
			defer generation.fills.Wait()
		}
		infoSnap := generation.infoSnapshot()
		facts := &probeCache{releaseID: res.Release.ID, info: infoSnap, warmReads: generation.warmReads, points: indexPointsOf(infoSnap.Keyframes), pointsSource: infoSnap.KeyframesSource}
		if len(facts.points) == 0 {
			facts.points = generation.timeMapSnapshot().Points
			facts.pointsSource = ""
		}
		if facts.info.Estimated || facts.info.StreamListIncomplete {
			facts = nil
		}
		if !metadata && (automaticReserve || reason == core.PrewarmDetail || reason == core.PrewarmNextEpisode) {
			info := generation.infoSnapshot()
			prefetchBytes = openingPrefetchBytes(prefetchBytes, generation.src.Size(), info.Duration)
		}

		// Publish before prefetch so a play request need not wait for
		// background IO on debrid/HTTP. Usenet still has to prove the
		// opening articles exist; takeWarm will not consume it until then.
		m.mu.Lock()
		e.res, e.probe, e.runtime, e.detailOnly = res, facts, title.Runtime, detailOnly
		if prefetchBytes <= 0 && e.wantHead > 0 && !detailOnly {
			// A next-episode request arrived while this metadata-only
			// warm-up was still resolving: it still owes the opening bytes.
			prefetchBytes = openingPrefetchBytes(e.wantHead, generation.src.Size(), generation.infoSnapshot().Duration)
		}
		e.headPlanned = prefetchBytes > 0 && !detailOnly
		m.mu.Unlock()
		e.ready.Do(func() { close(e.done) })
		if !usenetWarm(res) {
			e.markOpeningReady()
		}
		if facts != nil && !facts.info.Estimated {
			m.RecordReleaseProbe(ctx, res.Release, res.NZB, facts.info)
		}
		m.log.Debug("prewarm ready", "key", key, "reason", reason, "release", res.Release.Name, "prefetch", prefetchBytes, "detailOnly", detailOnly)
		if prefetchBytes <= 0 || detailOnly {
			e.markOpeningReady()
			return
		}
		resumeOffset := opts.StartOffset
		if reason == core.PrewarmDetail && resumeOffset <= 0 && m.deps.State != nil {
			if status, err := m.deps.State.Get(ctx, u.ID, key); err == nil {
				resumeOffset = status.ViewOffset
			}
		}
		warmOffset := int64(0)
		if resumeOffset > 0 && facts != nil {
			tm := TimeMap{Size: generation.src.Size(), Duration: facts.info.Duration, Points: facts.points}
			lo, hi := warmSpanFor(tm, resumeOffset, resumeOffset+25*time.Second)
			warmOffset = lo
			prefetchBytes = min(hi-lo, int64(256<<20))
		}
		if cfg.BudgetBytes > 0 {
			prefetchBytes = min(prefetchBytes, cfg.BudgetBytes/10)
		}
		prefetchCtx := ctx
		if !usenetWarm(res) {
			// These sources proved their opening during the probe. Warming
			// a window and its tail can yield independently of Play.
			prefetchCtx = fillCtx
		}
		if e.openingAborted() || prefetchCtx.Err() != nil {
			return
		}
		prefetchCtx = core.WithWarmReadWindow(core.WithReadOrigin(core.WithWarmExtras(prefetchCtx), "playback.prewarm", string(reason)), generation.warmReads)
		if err := m.deps.Engine.Prefetch(prefetchCtx, res.Release.ID, res.NZB, warmOffset, prefetchBytes); err != nil {
			if e.isAborted() || prefetchCtx.Err() != nil {
				return
			}
			if permanentSourceFailure(err) {
				// Leave a revocation owner for replacement until it settles.
				e.abandonOpening()
				m.mu.Lock()
				e.res, e.probe = nil, nil
				m.mu.Unlock()
				cancelFills()
				defer func() {
					m.mu.Lock()
					if m.warm[id] == e {
						m.removeWarmLocked(id)
					}
					m.mu.Unlock()
				}()
				m.rememberOpenFailure(session, res.Release, err)
				if m.ownerChoiceCovers(session, res.Release.ID) {
					return
				}
				if reason == core.PrewarmNextEpisode {
					replaceCtx, cancel := context.WithDeadline(e.extrasOwner, e.extrasUntil)
					_ = m.ReplaceWarmSource(replaceCtx, &u, key, caps, res.Release, resumeOffset, title.Runtime, err)
					cancel()
				} else {
					m.markBad(res.Release.ID, "opening prefetch: "+err.Error())
				}
				m.log.Warn("prepared opening rejected", "key", key, "release", res.Release.ID, "err", err)
			} else {
				// Play will not consume this unproven source; it opens the
				// remembered or a freshly resolved one. The entry stays for
				// the detail page's tracks.
				m.log.Info("opening prefetch incomplete", "key", key, "release", res.Release.ID, "err", err, "warmupEnded", ctx.Err() != nil)
			}
			return
		}
		e.markOpeningReady()
		m.log.Info("opening prefetch completed", "key", key, "release", res.Release.ID, "bytes", prefetchBytes)
		// Seek indexes are optional for starting playback. Keep filling one
		// under the warm-up budget, but never hold the ready signal for it.
		select {
		case <-generation.indexReady:
		case <-fillCtx.Done():
			return
		case <-ctx.Done():
			return
		}
		completeInfo := generation.infoSnapshot()
		complete := &probeCache{releaseID: res.Release.ID, info: completeInfo, warmReads: generation.warmReads, points: indexPointsOf(completeInfo.Keyframes), pointsSource: completeInfo.KeyframesSource}
		if len(complete.points) == 0 {
			complete.points = generation.timeMapSnapshot().Points
			complete.pointsSource = ""
		}
		if !complete.info.Estimated && !complete.info.StreamListIncomplete {
			m.mu.Lock()
			if m.warm[id] == e {
				e.probe = complete
			}
			m.mu.Unlock()
		}
	}()
	return true
}

// openingPrefetchBytes sizes a warm opening at about 25 s of media, between
// 8 MiB and 256 MiB; base is used while the duration is unknown.
func openingPrefetchBytes(base, size int64, duration time.Duration) int64 {
	if duration <= 0 {
		return base
	}
	return min(int64(256<<20), max(int64(8<<20), int64(float64(size)*25/duration.Seconds())))
}

// warmEntryHead prefetches the opening bytes of an already published warm
// entry. Engine.Prefetch from offset 0 also reads the file tail, where MKV
// cues live, so a player's first seek finds both ends warm. The caller holds
// one m.wg count.
func (m *Manager) warmEntryHead(id identity, e *warmEntry, user *core.User, key core.RatingKey, caps core.ClientCaps, res core.Resolution, probe *probeCache, base int64, resumeOffset time.Duration) {
	defer m.wg.Done()
	// Own the read like the entry's other optional warm reads: the extras
	// context carries the warm-extras marker and ends on revokeExtras.
	ctx, cancel := context.WithTimeout(core.WithIndexerPurpose(e.extrasOwner, core.IndexerPurposeWarmup), 45*time.Second)
	defer cancel()
	length := base
	var reads *core.WarmReadWindow
	if probe != nil {
		length = openingPrefetchBytes(base, probe.info.Size, probe.info.Duration)
		reads = probe.warmReads
	}
	if cfg := m.config().Cache; cfg.BudgetBytes > 0 {
		length = min(length, cfg.BudgetBytes/10)
	}
	ctx = core.WithReadOrigin(ctx, "playback.prewarm", string(core.PrewarmNextEpisode))
	if reads != nil {
		ctx = core.WithWarmReadWindow(ctx, reads)
	}
	if err := m.deps.Engine.Prefetch(ctx, res.Release.ID, res.NZB, 0, length); err != nil {
		if e.isAborted() || ctx.Err() != nil {
			return
		}
		if permanentSourceFailure(err) {
			// Probe success is not proof that the opening window is intact.
			// Leave a revocation owner for replacement until it settles.
			e.abandonOpening()
			m.mu.Lock()
			runtime := e.runtime
			m.mu.Unlock()
			defer func() {
				m.mu.Lock()
				if m.warm[id] == e {
					m.removeWarmLocked(id)
				}
				m.mu.Unlock()
			}()
			u := *user
			replaceCtx, cancelReplace := context.WithDeadline(e.extrasOwner, e.extrasUntil)
			_ = m.ReplaceWarmSource(replaceCtx, &u, key, caps, res.Release, resumeOffset, runtime, err)
			cancelReplace()
			m.log.Warn("prepared opening rejected", "key", key, "release", res.Release.ID, "err", err)
		} else {
			m.log.Info("opening prefetch incomplete", "key", key, "release", res.Release.ID, "err", err, "warmupEnded", ctx.Err() != nil)
		}
		return
	}
	e.markOpeningReady()
	m.log.Info("opening prefetch completed", "key", key, "release", res.Release.ID, "bytes", length)
}

func (m *Manager) nextWarmResolution(ctx context.Context, s *session, tried *[]string, audioRejected []core.Release, alternates []core.Release) (*core.Resolution, error) {
	if m.deps.Vault == nil || len(alternates) == 0 {
		return nil, core.ErrNotAvailable
	}
	exclude := append(slices.Clone(*tried), s.caps.BroadcastExclude...)
	m.mu.Lock()
	for id := range m.openFailures[s.ident.key] {
		if !slices.Contains(exclude, id) {
			exclude = append(exclude, id)
		}
	}
	m.mu.Unlock()
	gate := m.preferenceGate(s, exclude)
	for i, alt := range alternates {
		if alt.ID == "" || !m.sourceAllowedByAlwaysUsenet(alt) || !m.ownerPinAllows(s, alt.ID) || gate.blocks(alt.ID) || !m.channelSourceAllowed(s, alt) || m.titleReleaseRejected(ctx, s.ident.key, alt) || m.releaseNamesakeRejected(ctx, s, alt) || slices.Contains(exclude, alt.ID) || audioExcluded(audioRejected, alt) || !m.releaseMatchesTitle(ctx, alt, s.title) {
			continue
		}
		vk := vault.KeyOf(alt)
		if vk == "" && strings.HasPrefix(alt.ContentID, "nzb:") {
			vk = vault.Key(alt.ContentID)
		}
		if vk == "" {
			continue
		}
		rec, err := m.deps.Vault.Get(ctx, vk)
		if err != nil || rec == nil || len(rec.XML) == 0 {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			continue
		}
		return &core.Resolution{
			Title:      s.ident.key,
			Release:    alt,
			NZB:        rec.XML,
			Alternates: slices.Clone(alternates[i+1:]),
			ResolvedAt: m.now(),
		}, nil
	}
	return nil, core.ErrNotAvailable
}

// lastPlayedResolution is the release that last served the viewer's title,
// for a detail warm-up whose Resolve found no source. Unlike
// resumeResolution it does not require the profile selection key the
// release was chosen under, so a page opened with other capabilities (home
// versus away) still lists that file's stored tracks. The release must
// still match the title, be allowed by the source preference, carry no open
// failure or title rejection, satisfy the current profile's release rules
// and original-audio language, and fit these caps and the profile's height,
// codec, HDR and size bounds as far as its name and size tell.
// resumePoint already drops a blocked release and an episode payload for
// another episode. The warm entry built from it is detailOnly: Play
// discards it and selects under its own profile.
func (m *Manager) lastPlayedResolution(ctx context.Context, userID int64, title *core.Title, profile core.QualityProfile, caps core.ClientCaps) *core.Resolution {
	rp, err := m.resumePointForTitle(ctx, userID, title.Key, title, true)
	if err != nil || rp == nil || len(rp.NZB) == 0 || !m.resumeSourceAllowed(rp.Release) ||
		!m.rememberedReleaseMatchesTitle(ctx, rp.Release, title) || m.titleReleaseRejected(ctx, title.Key, rp.Release) {
		return nil
	}
	lang := strings.TrimSpace(title.Language)
	if !rememberedOriginalAudioCurrent(profile, rp.originalLanguage, lang, rp.Release) {
		return nil
	}
	if pol, err := releasepolicy.Compile(profile.ReleaseRules); err != nil || pol.Evaluate(rp.Release, releasepolicy.Context{OriginalLanguage: lang}).Rejected {
		return nil
	}
	res := &core.Resolution{Title: title.Key, Release: rp.Release, NZB: rp.NZB, HealthVerified: rp.HealthVerified, ResolvedAt: rp.UpdatedAt}
	if !warmAcceptable(&warmEntry{res: res, profileObj: profile, runtime: title.Runtime}, profile, caps, lang) {
		return nil
	}
	return res
}

const (
	// onDemandWarmHold is how long a detail page must stay the device's
	// current title before its warm-up may open an add-on stream: opening
	// another title's page aborts the warm-up first.
	onDemandWarmHold = 2500 * time.Millisecond
	// One add-on stream per viewer per onDemandWarmViewerGap, and at most
	// onDemandWarmAddonLimit per add-on per onDemandWarmAddonWindow.
	onDemandWarmViewerGap   = time.Minute
	onDemandWarmAddonLimit  = 6
	onDemandWarmAddonWindow = 10 * time.Minute
)

// onDemandWarmAdmit is the budget behind core.WithOnDemandWarm for one
// warm-up: after the hold, the entry must still be the device's current
// warm-up, the viewer must not have warmed an add-on stream within the gap,
// and the add-on must be under its window limit.
func (m *Manager) onDemandWarmAdmit(ctx context.Context, id identity, e *warmEntry, started time.Time, hold time.Duration) func(core.Release) bool {
	return func(rel core.Release) bool {
		if !e.isPromoted() {
			if wait := time.Until(started.Add(hold)); wait > 0 {
				t := time.NewTimer(wait)
				select {
				case <-t.C:
				case <-e.promoted:
					t.Stop()
				case <-ctx.Done():
					t.Stop()
					return false
				}
			}
		}
		if ctx.Err() != nil || !core.IsSpeculative(ctx) || e.isPromoted() {
			return ctx.Err() == nil // Play took the warm-up over: normal rules apply
		}
		addon := rel.IndexerID
		if addon == "" {
			addon = rel.Indexer
		}
		now := m.now()
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.closed || m.warm[id] != e {
			return false
		}
		if at, ok := m.onDemandWarmAt[id.userID]; ok && now.Sub(at) < onDemandWarmViewerGap {
			return false
		}
		recent := m.onDemandWarmByAddon[addon][:0]
		for _, at := range m.onDemandWarmByAddon[addon] {
			if now.Sub(at) < onDemandWarmAddonWindow {
				recent = append(recent, at)
			}
		}
		if len(recent) >= onDemandWarmAddonLimit {
			m.onDemandWarmByAddon[addon] = recent
			return false
		}
		if m.onDemandWarmAt == nil {
			m.onDemandWarmAt = map[int64]time.Time{}
		}
		if m.onDemandWarmByAddon == nil {
			m.onDemandWarmByAddon = map[string][]time.Time{}
		}
		m.onDemandWarmAt[id.userID] = now
		m.onDemandWarmByAddon[addon] = append(recent, now)
		m.log.Info("warm-up opens one add-on stream", "key", id.key, "release", rel.Name, "addon", rel.Indexer)
		return true
	}
}

// warmFacts are the release properties a Play-time profile is checked
// against, from the cached probe when there is one, else the parsed
// release name.
type warmFacts struct {
	height   int
	codec    string
	hdr      bool
	dv       bool
	size     int64
	duration time.Duration
	bitrate  int
	known    bool // at least one property was known
}

func (e *warmEntry) facts() warmFacts {
	var f warmFacts
	if e.probe != nil {
		info := e.probe.info
		f.size, f.duration = info.Size, info.Duration
		f.bitrate = info.BitrateKbps
		if v := info.Video(); v != nil {
			f.height, f.codec = warmResolutionHeight(v.Width, v.Height), v.Codec
			f.hdr = v.ColorTransfer == "smpte2084" || v.ColorTransfer == "arib-std-b67"
			f.dv = v.DolbyVision
		}
		f.known = f.height > 0 || f.codec != "" || f.size > 0
		return f
	}
	if e.res != nil {
		ri := e.res.Release.Info
		f.height, f.codec, f.hdr, f.dv = ri.Height, ri.VideoCodec, ri.HDR10, ri.DolbyVision
		f.size, f.duration = e.res.Release.Size, e.runtime
		f.known = f.height > 0 || f.codec != "" || f.size > 0
	}
	return f
}

// warmAcceptable reports whether the warm release is acceptable for the
// Play-time profile and caps. The detail request that produced the warm
// entry derived caps without decision query params or the client-profile
// extra, so its profile name frequently differs from the Play-time one
// for the same device; equality is sufficient but not required. Unknown
// properties never reject; with no facts at all, the Play-time profile
// must be at least as permissive as the warm one.
func warmAcceptable(e *warmEntry, profile core.QualityProfile, caps core.ClientCaps, originalLanguage string) bool {
	if e == nil || e.res == nil {
		return false
	}
	if !reflect.DeepEqual(e.profileObj.ReleaseRules, profile.ReleaseRules) ||
		!reflect.DeepEqual(e.profileObj.PluginScores, profile.PluginScores) {
		return false
	}
	if e.originalAudio && e.originalLanguage != strings.TrimSpace(originalLanguage) {
		return false
	}
	f := e.facts()
	if caps.Download && !sourceFitsBitrate(f.size, f.duration, f.bitrate, caps.MaxBitrateKbps) {
		return false
	}
	if !f.known {
		w := e.profileObj
		heightOK := profile.MaxHeight == 0 || w.MaxHeight == 0 || profile.MaxHeight >= w.MaxHeight
		return heightOK && profile.MinHeight <= w.MinHeight &&
			(profile.AllowHDR || !w.AllowHDR) && (profile.AllowDolbyVision || !w.AllowDolbyVision)
	}
	capHeight := profile.MaxHeight
	if caps.Download && caps.MaxHeight > 0 && (capHeight == 0 || caps.MaxHeight < capHeight) {
		capHeight = caps.MaxHeight
	}
	if capHeight > 0 && f.height > capHeight {
		return false
	}
	if profile.MinHeight > 0 && f.height > 0 && f.height < profile.MinHeight {
		return false
	}
	if (caps.Download || caps.NoVideoTranscode) && !caps.DeferSourceCodecValidation && f.codec != "" && len(caps.VideoCodecs) > 0 && !caps.SupportsVideo(f.codec) {
		return false
	}
	if f.hdr && !(profile.AllowHDR && (!caps.Download || caps.HDR10)) {
		return false
	}
	if f.dv && !(profile.AllowDolbyVision && (!caps.Download || caps.DolbyVision)) {
		return false
	}
	if f.size > 0 && f.duration > 0 {
		mbPerMin := float64(f.size) / (1024 * 1024) / f.duration.Minutes()
		minMBPerMin, maxMBPerMin := profile.SizeBoundsForKey(e.res.Title)
		if maxMBPerMin > 0 && mbPerMin > maxMBPerMin {
			return false
		}
		if minMBPerMin > 0 && mbPerMin < minMBPerMin {
			return false
		}
	}
	return true
}

// hasExactProbe is called under Manager.mu.
func (e *warmEntry) hasExactProbe() bool {
	select {
	case <-e.done:
		return e.probe != nil && !e.probe.info.Estimated && len(e.probe.info.Streams) > 0
	default:
		return false
	}
}

func (m *Manager) findWarmEntryLocked(user *core.User, caps core.ClientCaps, key core.RatingKey, now time.Time) *warmEntry {
	if caps.ClientID != "" {
		if surf := m.playbackSurface(string(caps.Protocol)); surf != "" {
			if e := m.warm[identity{userID: user.ID, clientID: caps.ClientID, key: key, surface: surf}]; e != nil && now.Before(e.expires) {
				return e
			}
		}
		if e := m.warm[identity{userID: user.ID, clientID: caps.ClientID, key: key}]; e != nil && now.Before(e.expires) {
			return e
		}
	}
	if m.deps.SelectProfile == nil {
		return nil
	}
	pk := profileKey(m.selectProfile(caps, user, key))
	for ident, e := range m.warm {
		if ident.userID == user.ID && ident.key == key && now.Before(e.expires) && e.profileKey == pk {
			return e
		}
	}
	return nil
}

// DiscardWarm drops and cancels the warm entry for this user/client/key, so
// the next Prepare resolves afresh. The broker calls it when a device's caps
// widened after a detail page warmed the title with its earlier caps.
func (m *Manager) DiscardWarm(user *core.User, caps core.ClientCaps, key core.RatingKey) {
	if user == nil || caps.ClientID == "" {
		return
	}
	id := identity{userID: user.ID, clientID: caps.ClientID, key: key, surface: m.playbackSurface(string(caps.Protocol))}
	m.mu.Lock()
	m.removeWarmLocked(id)
	m.mu.Unlock()
}

// WarmProbeInfo returns the probed media info of a completed warm-up for
// this user/client/key, for metadata/play-queue rendering before Play
// (core.WarmProber). It never blocks on a warm-up still in flight and never
// consumes the entry: the later Play still takes it via takeWarmResolution.
func (m *Manager) WarmProbeInfo(user *core.User, caps core.ClientCaps, key core.RatingKey) (core.MediaInfo, bool) {
	info, _, ok := m.WarmProbeRelease(user, caps, key)
	return info, ok
}

// WarmProbeRelease pairs the probe with the release it describes.
func (m *Manager) WarmProbeRelease(user *core.User, caps core.ClientCaps, key core.RatingKey) (core.MediaInfo, string, bool) {
	if user == nil || caps.ClientID == "" {
		return core.MediaInfo{}, "", false
	}
	now := m.now()
	m.mu.Lock()
	e := m.findWarmEntryLocked(user, caps, key, now)
	m.mu.Unlock()
	if e == nil {
		return core.MediaInfo{}, "", false
	}
	select {
	case <-e.done:
	default:
		return core.MediaInfo{}, "", false
	}
	m.mu.Lock()
	probe := e.probe
	m.mu.Unlock()
	if probe == nil || probe.info.Estimated || len(probe.info.Streams) == 0 {
		return core.MediaInfo{}, "", false
	}
	return probe.info, probe.releaseID, true
}

// WaitWarmProbe waits up to budget for an already-scheduled warm-up for this
// user/client/key to finish probing, returning its probed media info when
// ready (core.WarmProbeWaiter). It never cancels the background warm-up when
// budget expires.
func (m *Manager) WaitWarmProbe(ctx context.Context, user *core.User, caps core.ClientCaps, key core.RatingKey, budget time.Duration) (core.MediaInfo, bool) {
	if user == nil || caps.ClientID == "" {
		return core.MediaInfo{}, false
	}
	if info, ok := m.WarmProbeInfo(user, caps, key); ok || budget <= 0 {
		return info, ok
	}
	now := m.now()
	m.mu.Lock()
	e := m.findWarmEntryLocked(user, caps, key, now)
	m.mu.Unlock()
	if e == nil {
		return core.MediaInfo{}, false
	}
	timer := time.NewTimer(budget)
	defer timer.Stop()
	select {
	case <-e.done:
	case <-ctx.Done():
		return core.MediaInfo{}, false
	case <-timer.C:
		return core.MediaInfo{}, false
	}
	return m.WarmProbeInfo(user, caps, key)
}

func waitWarmChan(ctx context.Context, ch <-chan struct{}, deadline time.Time) bool {
	if ch == nil {
		return true
	}
	select {
	case <-ch:
		return true
	default:
	}
	d := time.Until(deadline)
	if d <= 0 {
		return false
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ch:
		return true
	case <-ctx.Done():
		return false
	case <-timer.C:
		return false
	}
}

func warmSelectionMatches(e *warmEntry, profile core.QualityProfile, caps core.ClientCaps) bool {
	return e.profileKey == profileKey(profile) &&
		releaseparse.EffectiveThreeDMode(profile.ThreeDMode, e.caps) == releaseparse.EffectiveThreeDMode(profile.ThreeDMode, caps) &&
		slices.Equal(e.caps.VideoCodecs, caps.VideoCodecs) &&
		e.caps.MaxHeight == caps.MaxHeight && e.caps.MaxBitrateKbps == caps.MaxBitrateKbps &&
		e.caps.ExplicitMaxBitrate == caps.ExplicitMaxBitrate &&
		e.caps.HDR10 == caps.HDR10 && e.caps.DolbyVision == caps.DolbyVision
}

// compatibleWarmLocked shares an opening that already has play intent.
// Speculative detail warms stay scoped to their original client. A promoted
// probe may still provide finished facts with different decoder caps.
func (m *Manager) compatibleWarmLocked(id identity, profile core.QualityProfile, caps core.ClientCaps, now time.Time, exactSelection bool) (identity, *warmEntry) {
	var matchID identity
	var match *warmEntry
	var matchSelection bool
	for owner, e := range m.warm {
		if (!e.playProbe && !e.isPromoted()) || owner == id || owner.userID != id.userID ||
			owner.key != id.key || owner.surface != id.surface || !now.Before(e.expires) {
			continue
		}
		same := warmSelectionMatches(e, profile, caps)
		if !same {
			if exactSelection {
				continue
			}
			select {
			case <-e.done:
			default:
				continue
			}
		}
		if match == nil || same && !matchSelection || same == matchSelection && e.expires.After(match.expires) {
			matchID, match, matchSelection = owner, e, same
		}
	}
	return matchID, match
}

// takeWarmResolution consumes the warm entry for id when its release is
// acceptable for the Play-time profile and caps (and, for a variant,
// is the picked release); an unacceptable entry is discarded.
func (m *Manager) takeWarmResolution(ctx context.Context, id identity, profile core.QualityProfile, caps core.ClientCaps, prefer, originalLanguage string) (taken *warmEntry) {
	// Warm facts are keyed by viewer/device/title, then checked against the
	// selected release below; a plan's variant identity is not a warm key.
	id = identity{userID: id.userID, clientID: id.clientID, key: id.key, surface: id.surface}
	now := m.now()
	m.mu.Lock()
	warmID := id
	e := m.warm[id]
	if e != nil && !now.Before(e.expires) {
		m.removeWarmLocked(id)
		e = nil
	}
	if e == nil {
		// Clientless native players (such as Plezy's libmpv) drop
		// X-Plex-Client-Identifier on /library/parts reads and receive a
		// synthetic native-* device ID. Let Play join a play-intent or
		// promoted warm flight started by the viewer's metadata re-ask so
		// file.mkv reuses the same resolution and probe without repeating work.
		warmID, e = m.compatibleWarmLocked(id, profile, caps, now, false)
	}
	if e == nil {
		m.mu.Unlock()
		return nil
	}
	// Only promote a flight with the same decoder and bandwidth inputs.
	// A different device's finished facts may still be re-ranked below.
	sameSelection := warmSelectionMatches(e, profile, caps)
	m.mu.Unlock()
	if caps.Protocol == "jellyfin" && core.IsPlaybackDelivery(ctx) && !e.playProbe && !e.isPromoted() {
		// A Jellyfin detail page can warm from inferred caps (ReadTracks),
		// so only a warm-up made with Play's own selection inputs stands in
		// for it. Queue prefetches never get here: mediabrowser drops their
		// playback delivery mark (deferQueuedPlayback). A running warm-up
		// with the same selection is joined like on the other frontends:
		// promoted to Play's foreground work, waited for up to takeWarmBudget.
		if !sameSelection {
			return nil
		}
		select {
		case <-e.done:
			if !e.openingProven() {
				return nil
			}
		default:
			joined := time.Now()
			defer func() {
				m.log.Info("jellyfin play joined a running warm-up", "key", id.key, "waited_ms", time.Since(joined).Milliseconds(),
					"promoted", e.foreground != nil, "taken", taken != nil)
			}()
		}
	}
	// Once Play is waiting, this is foreground preparation. Keep its
	// existing resolve/open/probe work instead of cancelling it at the
	// speculative deadline and repeating it on Play's critical path.
	if sameSelection {
		m.mu.Lock()
		claimed := m.warm[warmID] == e && m.now().Before(e.expires) && e.claimOpening()
		m.mu.Unlock()
		if !claimed {
			return nil
		}
		defer e.releaseOpeningClaim()
		if e.foreground != nil && warmID == id {
			select {
			case e.foreground <- ctx:
			default:
			}
		}
	}
	plexPlay := caps.Protocol == "plex" && core.ExplicitPlay(ctx)
	if sameSelection && !e.nextEpisode && (e.playProbe || e.isPromoted() || plexPlay) && isAutoVersionSelector(prefer) {
		// A promoted detail search may still be waiting for the whole
		// indexer fleet. Prepare can use its partial results through the
		// foreground resolver. Keep joining once it has picked a source,
		// so an in-progress container probe is still reusable.
		// A Plex Play that took ownership above must wait for this same
		// resolve to finish, even if no source was picked within 400 ms.
		if !e.playProbe && !plexPlay {
			select {
			case <-e.done:
			default:
				if !waitWarmChan(ctx, e.sourced, time.Now().Add(takeWarmBudget)) {
					return nil
				}
			}
		}
		select {
		case <-e.done:
		case <-ctx.Done():
			return nil
		}
		if e.opened != nil && !waitWarmChan(ctx, e.opened, time.Now().Add(takeWarmOpeningWait)) {
			return nil
		}
	} else {
		deadline := time.Now().Add(takeWarmBudget)
		if !waitWarmChan(ctx, e.done, deadline) {
			return nil
		}
		if e.opened != nil && !waitWarmChan(ctx, e.opened, deadline) {
			// Probe published but the usenet opening is still unproven.
			// Let Play resolve a cached debrid remux instead of waiting.
			return nil
		}
	}
	if !e.openingProven() {
		// The warm-up ended without proving the usenet opening (#779).
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.warm[warmID] != e {
		return nil
	}
	if e.detailOnly {
		// The last played release, kept for the detail page's tracks;
		// Play selects its own source.
		if warmID == id {
			m.removeWarmLocked(warmID)
		}
		return nil
	}
	if !isAutoVersionSelector(prefer) && (e.res == nil || !e.res.MatchesVersion(prefer)) {
		return nil // keep it: a plain Prepare may still use it
	}
	blocked := e.res != nil && m.releaseBlocked(ctx, e.res.Release.ID)
	if !warmAcceptable(e, profile, caps, originalLanguage) || blocked {
		if warmID == id {
			m.removeWarmLocked(warmID)
		}
		return nil
	}
	e.cancelMu.Lock()
	e.openingTaken = true
	e.cancelMu.Unlock()
	if e.probe == nil {
		if warmID == id {
			m.removeWarmLocked(warmID)
		}
	} else {
		e.expires = m.now().Add(preResolveTTL)
	}
	// Return an immutable snapshot: the background index fill may replace
	// e.probe after the ready signal.
	res := *e.res
	if res.ProfileIdentity == "" {
		res.ProfileIdentity = e.profileKey
	}
	return &warmEntry{res: &res, probe: e.probe}
}

// InvalidateTitle drops the warm (pre-resolved) entries for a title, from
// both the detail and speculative budgets, so the next Play resolves
// afresh — after the owner pins, unpins, blocks or unblocks a release, or
// forgets a title's search. Stored source choices are invalidated too,
// with their keyframe indexes and probes; watch progress remains intact.
// A show or season key
// also drops its episodes' entries. A warm-up still in flight finishes into
// nothing. It returns how many warm entries were dropped.
func (m *Manager) InvalidateTitle(key core.RatingKey) int {
	if key == 0 {
		return 0
	}
	m.mu.Lock()
	m.forgetStalePrefersLocked(key)
	n := 0
	for id, e := range m.warm {
		if titleIncludes(key, id.key) {
			delete(m.warm, id)
			e.abort()
			n++
		}
	}
	m.mu.Unlock()
	if m.resume != nil {
		ctx, cancel := context.WithTimeout(m.ctx, 5*time.Second)
		defer cancel()
		sessions := map[resumeKey]bool{}
		m.mu.Lock()
		for _, s := range m.sessions {
			sessions[resumeKey{s.ident.userID, s.ident.key}] = true
		}
		m.mu.Unlock()
		if err := m.resume.invalidateTitle(ctx, key, sessions); err != nil {
			m.log.Warn("invalidate remembered source", "key", key, "err", err)
		}
	}
	return n
}

func titleIncludes(parent, key core.RatingKey) bool {
	switch {
	case key == parent:
		return true
	case key.Kind() != core.KindEpisode:
		return false
	case parent.Kind() == core.KindShow:
		return key.TMDB() == parent.TMDB()
	case parent.Kind() == core.KindSeason:
		return key.Parent() == parent
	}
	return false
}

func (m *Manager) releaseBlockedLocally(id string) bool {
	local, ok := m.deps.Resolver.(interface{ LocalReleaseBlocked(string) bool })
	return ok && local.LocalReleaseBlocked(id)
}

func (m *Manager) releaseBlocked(ctx context.Context, id string) bool {
	if m.releaseBlockedLocally(id) {
		return true
	}
	if blocked, ok := preloadedReleaseBlocked(ctx, id); ok {
		return blocked
	}
	if checker, ok := m.deps.Resolver.(core.ReleaseBlockChecker); ok {
		blocked, err := checker.ReleaseBlocked(ctx, id)
		return blocked || err != nil
	}
	return false
}

func (m *Manager) hasActivePlaybackLocked() bool {
	if m.pendingN > 0 {
		return true
	}
	for _, s := range m.sessions {
		s.mu.Lock()
		active := s.stopAt.IsZero() && s.viewerState != "paused"
		s.mu.Unlock()
		if active {
			return true
		}
	}
	return false
}

// userPlaybackActiveLocked reports a playback of userID that is starting
// or playing (not paused or stopped).
func (m *Manager) userPlaybackActiveLocked(userID int64) bool {
	if m.pending[userID] > 0 {
		return true
	}
	for _, s := range m.sessions {
		if s.ident.userID != userID {
			continue
		}
		s.mu.Lock()
		active := s.stopAt.IsZero() && s.viewerState != "paused"
		s.mu.Unlock()
		if active {
			return true
		}
	}
	return false
}

// warmResolutionHeight normalizes cinemascope/anamorphic dimensions (e.g.
// 1920x800 or 3840x1600) to their nominal vertical tier so profile MinHeight
// checks (such as 1080p) do not reject wide-aspect 1080p/4K releases.
func warmResolutionHeight(w, h int) int {
	tier := core.ResolutionTier(w, h)
	if tier >= 720 {
		return max(tier, h)
	}
	return h
}

// recordWarmMissLocked remembers a warm-up that ended without a source.
// The memo is bounded: expired entries go first, then the oldest.
func (m *Manager) recordWarmMissLocked(id identity) {
	now := m.now()
	if len(m.warmMisses) >= maxWarmMisses {
		var oldest identity
		var at time.Time
		for ident, t := range m.warmMisses {
			if now.Sub(t) >= warmMissTTL {
				delete(m.warmMisses, ident)
				continue
			}
			if at.IsZero() || t.Before(at) {
				oldest, at = ident, t
			}
		}
		if len(m.warmMisses) >= maxWarmMisses {
			delete(m.warmMisses, oldest)
		}
	}
	m.warmMisses[id] = now
}
