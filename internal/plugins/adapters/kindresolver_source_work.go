package adapters

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/plugins"
)

const (
	maxSourceWorkFlights        = 256
	maxReleaseFilesCacheEntries = 256
	releaseFilesCacheTTL        = 15 * time.Minute
	maxSourceHandoffEntries     = 128
	sourceHandoffTTL            = 60 * time.Second

	// maxDetachedListingsPerPlugin bounds the release_files listings one
	// plugin may start with detach:true at a time.
	maxDetachedListingsPerPlugin = 3

	resolvePrepareBudget       = 90 * time.Second
	resolveProgressIdleTTL     = 2 * time.Minute
	maxStalledResolveSlices    = 3
	maxResolveProgressEntries  = 512
	maxResolveProgressWorkKeys = 128
)

type sourceWorkFlight struct {
	done       chan struct{}
	cancel     context.CancelFunc
	abandoned  bool
	finished   bool
	ok         bool
	handoffRun bool
	res        any
	err        error
}

type cachedReleaseFiles struct {
	files []core.ReleaseFile
	// probeSkipped marks a listing made without the content probe: its sizes
	// are approximate, so a full listing must not read it as complete.
	probeSkipped bool
	expiresAt    time.Time
	lastUsed     time.Time
}

type sourceHandoffEntry struct {
	cands     []core.SourceCandidate
	expiresAt time.Time
}

type resolveProgressEntry struct {
	startedAt     time.Time
	lastAt        time.Time
	stalledSlices int
	seenWorkKeys  map[string]struct{}
}

// runDetachedSourceFlight executes fn on a context detached from caller
// cancellation (preserving context values such as background budgets and
// indexer purpose) and bounded by timeout. Concurrent callers with the same
// flightKey join the single in-flight probe. If the caller's context expires
// first (for example, the plugin exhausts its /resolve slice), the probe finishes in the
// background so its cached result is ready for the next resolve slice.
//
// When onAbandonedDone is non-nil, it is invoked at most once if the probe
// succeeds after at least one waiter timed out, letting non-cached backends
// (such as torrent file listings) hand off their finished result to the next
// slice without caching normal synchronous calls.
func (r *KindResolver) runDetachedSourceFlight(
	ctx context.Context,
	flightKey string,
	timeout time.Duration,
	fn func(workCtx context.Context) (any, error),
	onAbandonedDone func(res any),
) (res any, joined bool, err error) {
	return r.runSourceFlight(ctx, flightKey, timeout, fn, onAbandonedDone, true, 0)
}

// runDetachedSourceFlightWithin is runDetachedSourceFlight that stops waiting
// after maxWait (0 means no cap). On expiry the flight keeps running and the
// call returns errReleaseFilesStarted, the same answer a detached start gives,
// so a later call with the same key joins it.
func (r *KindResolver) runDetachedSourceFlightWithin(
	ctx context.Context,
	flightKey string,
	timeout time.Duration,
	fn func(workCtx context.Context) (any, error),
	onAbandonedDone func(res any),
	maxWait time.Duration,
) (res any, joined bool, err error) {
	return r.runSourceFlight(ctx, flightKey, timeout, fn, onAbandonedDone, true, maxWait)
}

// runSourceFlight is runDetachedSourceFlight with a choice of waiting. With
// wait false it registers or joins the flight and returns at once, without a
// result; the flight runs to its timeout on its own. A positive maxWait caps
// how long a waiting call blocks: when it expires the call returns
// errReleaseFilesStarted and the flight keeps running.
func (r *KindResolver) runSourceFlight(
	ctx context.Context,
	flightKey string,
	timeout time.Duration,
	fn func(workCtx context.Context) (any, error),
	onAbandonedDone func(res any),
	wait bool,
	maxWait time.Duration,
) (res any, joined bool, err error) {
	if r == nil {
		return nil, false, core.ErrNotAvailable
	}

	r.sourceFlightMu.Lock()
	if r.sourceFlightsClosed {
		r.sourceFlightMu.Unlock()
		return nil, false, context.Canceled
	}
	fl, exists := r.sourceFlights[flightKey]
	if !exists {
		if cerr := ctx.Err(); cerr != nil {
			r.sourceFlightMu.Unlock()
			return nil, false, cerr
		}
		if len(r.sourceFlights) >= maxSourceWorkFlights {
			r.sourceFlightMu.Unlock()
			if !wait {
				return nil, false, &plugins.RateLimitError{Message: "too many source listings in flight"}
			}
			wctx, cancel := withHardTimeout(ctx, timeout)
			defer cancel()
			out, ferr := fn(wctx)
			return out, false, ferr
		}
		workCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
		fl = &sourceWorkFlight{
			done:   make(chan struct{}),
			cancel: cancel,
		}
		if r.sourceFlights == nil {
			r.sourceFlights = make(map[string]*sourceWorkFlight)
		}
		r.sourceFlights[flightKey] = fl
		r.sourceFlightWG.Add(1)
		go func() {
			defer r.sourceFlightWG.Done()
			defer cancel()
			var (
				out  any
				ferr error
			)
			defer func() {
				if p := recover(); p != nil {
					ferr = fmt.Errorf("kindresolver: source probe panic: %v", p)
				}
				ok := ferr == nil && workCtx.Err() == nil
				r.sourceFlightMu.Lock()
				fl.res = out
				fl.err = ferr
				fl.finished = true
				fl.ok = ok
				if r.sourceFlights[flightKey] == fl {
					delete(r.sourceFlights, flightKey)
				}
				runHandoff := fl.abandoned && ok && !fl.handoffRun && onAbandonedDone != nil
				if runHandoff {
					fl.handoffRun = true
				}
				r.sourceFlightMu.Unlock()
				if runHandoff {
					onAbandonedDone(out)
				}
				close(fl.done)
			}()
			out, ferr = fn(workCtx)
		}()
	}
	r.sourceFlightMu.Unlock()

	if !wait {
		return nil, exists, nil
	}

	select {
	case <-fl.done:
		return fl.res, exists, fl.err
	default:
	}

	var capC <-chan time.Time
	if maxWait > 0 {
		timer := time.NewTimer(maxWait)
		defer timer.Stop()
		capC = timer.C
	}

	select {
	case <-fl.done:
		return fl.res, exists, fl.err
	case <-capC:
		r.sourceFlightMu.Lock()
		fl.abandoned = true
		r.sourceFlightMu.Unlock()
		return nil, exists, errReleaseFilesStarted
	case <-ctx.Done():
		r.sourceFlightMu.Lock()
		fl.abandoned = true
		runHandoff := fl.finished && fl.ok && !fl.handoffRun && onAbandonedDone != nil
		var handoffRes any
		if runHandoff {
			fl.handoffRun = true
			handoffRes = fl.res
		}
		r.sourceFlightMu.Unlock()
		if runHandoff {
			onAbandonedDone(handoffRes)
		}
		return nil, exists, ctx.Err()
	}
}

func (r *KindResolver) closeSourceFlights() {
	if r == nil {
		return
	}
	r.sourceFlightMu.Lock()
	r.sourceFlightsClosed = true
	cancels := make([]context.CancelFunc, 0, len(r.sourceFlights))
	for key, fl := range r.sourceFlights {
		if fl.cancel != nil {
			cancels = append(cancels, fl.cancel)
		}
		delete(r.sourceFlights, key)
	}
	r.sourceFlightMu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	r.sourceFlightWG.Wait()
}

// lookupUsenetReleaseFiles returns a cached listing. A probe-less listing is
// returned only when allowProbeSkipped is set (the caller asked to skip the
// probe); a full listing is always acceptable.
func (r *KindResolver) lookupUsenetReleaseFiles(releaseKey string, allowProbeSkipped bool) ([]core.ReleaseFile, bool, bool) {
	if r == nil || releaseKey == "" {
		return nil, false, false
	}
	now := r.now()
	r.releaseFilesMu.Lock()
	defer r.releaseFilesMu.Unlock()
	ent, ok := r.releaseFilesCache[releaseKey]
	if !ok || !ent.expiresAt.After(now) {
		if ok {
			delete(r.releaseFilesCache, releaseKey)
		}
		return nil, false, false
	}
	if ent.probeSkipped && !allowProbeSkipped {
		return nil, false, false
	}
	ent.lastUsed = now
	r.releaseFilesCache[releaseKey] = ent
	return cloneReleaseFiles(ent.files), ent.probeSkipped, true
}

func (r *KindResolver) storeUsenetReleaseFiles(releaseKey string, files []core.ReleaseFile, probeSkipped bool) {
	if r == nil || releaseKey == "" || len(files) == 0 {
		return
	}
	now := r.now()
	r.releaseFilesMu.Lock()
	defer r.releaseFilesMu.Unlock()
	if r.releaseFilesCache == nil {
		r.releaseFilesCache = make(map[string]cachedReleaseFiles)
	}
	for k, ent := range r.releaseFilesCache {
		if !ent.expiresAt.After(now) {
			delete(r.releaseFilesCache, k)
		}
	}
	if old, ok := r.releaseFilesCache[releaseKey]; ok && probeSkipped && !old.probeSkipped && old.expiresAt.After(now) {
		return // never replace a full listing with a probe-less one
	}
	for len(r.releaseFilesCache) >= maxReleaseFilesCacheEntries {
		var oldestKey string
		var oldestAt time.Time
		for k, ent := range r.releaseFilesCache {
			if oldestAt.IsZero() || ent.lastUsed.Before(oldestAt) {
				oldestKey = k
				oldestAt = ent.lastUsed
			}
		}
		if oldestKey == "" {
			break
		}
		delete(r.releaseFilesCache, oldestKey)
	}
	r.releaseFilesCache[releaseKey] = cachedReleaseFiles{
		files:        cloneReleaseFiles(files),
		probeSkipped: probeSkipped,
		expiresAt:    now.Add(releaseFilesCacheTTL),
		lastUsed:     now,
	}
}

func (r *KindResolver) takeSourceHandoff(key string) ([]core.SourceCandidate, bool) {
	if r == nil || key == "" {
		return nil, false
	}
	now := r.now()
	r.releaseFilesMu.Lock()
	defer r.releaseFilesMu.Unlock()
	ent, ok := r.sourceHandoffs[key]
	if !ok {
		return nil, false
	}
	delete(r.sourceHandoffs, key)
	if !ent.expiresAt.After(now) {
		return nil, false
	}
	return cloneSourceCandidates(ent.cands), true
}

func (r *KindResolver) storeSourceHandoff(key string, cands []core.SourceCandidate) {
	if r == nil || key == "" || len(cands) == 0 {
		return
	}
	now := r.now()
	r.releaseFilesMu.Lock()
	defer r.releaseFilesMu.Unlock()
	if r.sourceHandoffs == nil {
		r.sourceHandoffs = make(map[string]sourceHandoffEntry)
	}
	for k, ent := range r.sourceHandoffs {
		if !ent.expiresAt.After(now) {
			delete(r.sourceHandoffs, k)
		}
	}
	for len(r.sourceHandoffs) >= maxSourceHandoffEntries {
		var oldestKey string
		var oldestExp time.Time
		for k, ent := range r.sourceHandoffs {
			if oldestExp.IsZero() || ent.expiresAt.Before(oldestExp) {
				oldestKey = k
				oldestExp = ent.expiresAt
			}
		}
		if oldestKey == "" {
			break
		}
		delete(r.sourceHandoffs, oldestKey)
	}
	r.sourceHandoffs[key] = sourceHandoffEntry{
		cands:     cloneSourceCandidates(cands),
		expiresAt: now.Add(sourceHandoffTTL),
	}
}

func cloneReleaseFiles(in []core.ReleaseFile) []core.ReleaseFile {
	if len(in) == 0 {
		return nil
	}
	out := make([]core.ReleaseFile, len(in))
	for i, f := range in {
		if len(f.Members) > 0 {
			f.Members = slices.Clone(f.Members)
		}
		out[i] = f
	}
	return out
}

func cloneSourceCandidates(in []core.SourceCandidate) []core.SourceCandidate {
	if len(in) == 0 {
		return nil
	}
	out := make([]core.SourceCandidate, len(in))
	for i, c := range in {
		if c.FileIndex != nil {
			v := *c.FileIndex
			c.FileIndex = &v
		}
		if len(c.CachedBy) > 0 {
			c.CachedBy = slices.Clone(c.CachedBy)
		}
		if c.Score != nil {
			v := *c.Score
			c.Score = &v
		}
		if len(c.Files) > 0 {
			c.Files = cloneReleaseFiles(c.Files)
		}
		if c.UsenetCheck != nil {
			v := *c.UsenetCheck
			v.MissingFiles = slices.Clone(v.MissingFiles)
			c.UsenetCheck = &v
		}
		out[i] = c
	}
	return out
}

// allowTimeoutPreparing decides whether a guest timeout on /resolve reflects
// bounded forward progress (host source calls in flight, just completed, or a
// pending indexer search) worth continuing within this flight. An idle or
// stalled guest ends the flight and leaves retrying to the client.
func (r *KindResolver) allowTimeoutPreparing(fk resolveFlightKey, st *resolveSearchState) bool {
	if r == nil || st == nil {
		return false
	}
	hasPending, hasActivity, workKeys := st.timeoutProgressSnapshot()
	if !hasPending && !hasActivity {
		return false
	}
	now := r.now()
	r.progressMu.Lock()
	defer r.progressMu.Unlock()
	if r.resolveProgress == nil {
		r.resolveProgress = make(map[resolveFlightKey]*resolveProgressEntry)
	}
	for k, e := range r.resolveProgress {
		if now.Sub(e.lastAt) > resolveProgressIdleTTL {
			delete(r.resolveProgress, k)
		}
	}
	ent := r.resolveProgress[fk]
	if ent == nil || now.Sub(ent.lastAt) > resolveProgressIdleTTL {
		if len(r.resolveProgress) >= maxResolveProgressEntries {
			var oldestKey resolveFlightKey
			var oldestAt time.Time
			for k, e := range r.resolveProgress {
				if oldestAt.IsZero() || e.lastAt.Before(oldestAt) {
					oldestKey = k
					oldestAt = e.lastAt
				}
			}
			delete(r.resolveProgress, oldestKey)
		}
		ent = &resolveProgressEntry{
			startedAt:    now,
			lastAt:       now,
			seenWorkKeys: make(map[string]struct{}),
		}
		r.resolveProgress[fk] = ent
	}
	if now.Sub(ent.startedAt) >= resolvePrepareBudget {
		delete(r.resolveProgress, fk)
		return false
	}
	ent.lastAt = now

	newProgress := false
	for _, wk := range workKeys {
		if wk == "" {
			continue
		}
		if _, seen := ent.seenWorkKeys[wk]; !seen {
			newProgress = true
			if len(ent.seenWorkKeys) < maxResolveProgressWorkKeys {
				ent.seenWorkKeys[wk] = struct{}{}
			}
		}
	}
	if newProgress {
		ent.stalledSlices = 0
		return true
	}
	ent.stalledSlices++
	if ent.stalledSlices >= maxStalledResolveSlices {
		delete(r.resolveProgress, fk)
		return false
	}
	return true
}

func (r *KindResolver) clearResolveProgress(fk resolveFlightKey) {
	if r == nil {
		return
	}
	r.progressMu.Lock()
	delete(r.resolveProgress, fk)
	r.progressMu.Unlock()
}

func (r *KindResolver) clearPluginResolveProgress(pluginID string) {
	if r == nil || pluginID == "" {
		return
	}
	prefix := "pk:" + pluginID + ":"
	r.progressMu.Lock()
	for fk := range r.resolveProgress {
		if strings.HasPrefix(string(fk.ref), prefix) {
			delete(r.resolveProgress, fk)
		}
	}
	r.progressMu.Unlock()
}

// errReleaseFilesStarted is returned by a detached release_files call whose
// listing is now running; ResolveSources answers it with no candidates and
// ResolveSourcesWithResult with Started set.
var errReleaseFilesStarted = errors.New("kindresolver: release listing started")

// startDetachedReleaseFiles starts (or joins) the release_files flight for
// workKey and returns errReleaseFilesStarted without waiting for it. A plugin
// may start at most maxDetachedListingsPerPlugin new listings at a time; a
// call that only joins a running listing is free.
func (r *KindResolver) startDetachedReleaseFiles(
	ctx context.Context,
	pluginID string,
	workKey string,
	list func(workCtx context.Context) (any, error),
) error {
	r.sourceFlightMu.Lock()
	_, running := r.sourceFlights[workKey]
	if running {
		r.sourceFlightMu.Unlock()
		return errReleaseFilesStarted
	}
	if r.detachedListings[pluginID] >= maxDetachedListingsPerPlugin {
		r.sourceFlightMu.Unlock()
		return &plugins.RateLimitError{
			Message: fmt.Sprintf("at most %d detached release_files listings per plugin at a time", maxDetachedListingsPerPlugin),
		}
	}
	if r.detachedListings == nil {
		r.detachedListings = make(map[string]int)
	}
	r.detachedListings[pluginID]++
	r.sourceFlightMu.Unlock()

	release := func() {
		r.sourceFlightMu.Lock()
		if r.detachedListings[pluginID]--; r.detachedListings[pluginID] <= 0 {
			delete(r.detachedListings, pluginID)
		}
		r.sourceFlightMu.Unlock()
	}
	_, joined, err := r.runSourceFlight(ctx, workKey, sourceReleaseFilesTimeout, func(workCtx context.Context) (any, error) {
		defer release()
		return list(workCtx)
	}, nil, false, 0)
	if joined || err != nil {
		// No new flight runs list, so nothing else gives the slot back.
		release()
	}
	if err != nil {
		return err
	}
	return errReleaseFilesStarted
}
