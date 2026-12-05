package adapters

import (
	"context"
	"sync"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/logredact"
	"github.com/braedonsaunders/ether/internal/pluginitems"
)

const (
	// kindUpgradeFirstDelay is the wait between serving a provisional winner
	// and the first upgrade ask.
	kindUpgradeFirstDelay = 5 * time.Second
	// kindUpgradeGap separates two asks of one loop.
	kindUpgradeGap = 25 * time.Second
	// kindUpgradeMaxAsks bounds the asks of one loop.
	kindUpgradeMaxAsks = 4
	// kindUpgradeCallCap caps one ask's plugin call (the guest is told it).
	kindUpgradeCallCap = 9 * time.Second
	// kindUpgradeCooldown is the least time between two loops for one item.
	kindUpgradeCooldown = 10 * time.Minute
	// kindUpgradeSkipWait is the pause after an ask is skipped because a
	// press of the plugin is resolving.
	kindUpgradeSkipWait = 5 * time.Second
	// kindUpgradeTotal bounds one loop, skipped asks included.
	kindUpgradeTotal = 10 * time.Minute
	// kindUpgradeReleaseEvery and kindUpgradeReleaseGiveUp pace the wait for
	// the part's playback sessions to end before a release.
	kindUpgradeReleaseEvery  = 15 * time.Second
	kindUpgradeReleaseGiveUp = 30 * time.Minute
	// kindUpgradeMinFreeInstances is the plugin pool headroom an ask needs.
	kindUpgradeMinFreeInstances = 2
	// kindUpgradeMaxTracked bounds the items remembered for the cooldown.
	kindUpgradeMaxTracked = 512
	// kindUpgradeDBTimeout bounds the store calls of a release.
	kindUpgradeDBTimeout = 10 * time.Second
	// kindUpgradeQueueCap bounds the items waiting for a plugin's worker.
	kindUpgradeQueueCap = 32
	// kindUpgradeQueueTTL is the longest an item waits in the queue; after it
	// the item is dropped and re-triggers at its next open.
	kindUpgradeQueueTTL = 15 * time.Minute
)

// kindUpgrader drives the "upgrade ask" that follows a provisional winner: a
// plugin marks a source `provisional` when it expects a better copy (FLAC),
// and the host asks again in the background (client.upgrade=true) a few
// times. When an answer is led by a non-provisional source the lossy winner is
// released, once no playback session holds the part, so the next open takes
// the new lead. The zero value is ready to use.
type kindUpgrader struct {
	mu      sync.Mutex
	last    map[resolveFlightKey]time.Time // loop start per item, for the cooldown
	running map[string]bool                // plugin id -> a worker is running
	queue   map[string][]*upgradeJob       // plugin id -> items waiting for the worker (FIFO)
	stop    context.Context
	cancel  context.CancelFunc
	closed  bool

	// Test seams; nil means time.Now, a timer sleep and a real resolve flight.
	now   func() time.Time
	sleep func(ctx context.Context, d time.Duration) error
	ask   func(ctx context.Context, r *KindResolver, job *upgradeJob) (kindResolveResult, error)
	// poolFree returns the plugin's free pool instances; ok is false when
	// unknown (then the ask goes ahead). nil means the plugin manager.
	poolFree func(r *KindResolver, pluginID string) (free int, ok bool)
}

type upgradeJob struct {
	rec     pluginitems.KindRecord
	lib     core.Library
	item    core.KindItem
	partIdx *int
	winner  core.PlayableSource
	fk      resolveFlightKey
	base    context.Context // values of the play, never its cancellation
	queued  time.Time       // when the job joined the queue
}

func (u *kindUpgrader) clock() time.Time {
	if u.now != nil {
		return u.now()
	}
	return time.Now()
}

// poolRoom reports whether the plugin's pool has headroom for an ask beside
// the presses: at least kindUpgradeMinFreeInstances free instances.
func (u *kindUpgrader) poolRoom(r *KindResolver, pluginID string) bool {
	free, ok := 0, false
	if u.poolFree != nil {
		free, ok = u.poolFree(r, pluginID)
	} else if r.mgr != nil {
		if st, found := r.mgr.PoolStats(pluginID); found {
			free, ok = st.Size-st.InUse, true
		}
	}
	return !ok || free >= kindUpgradeMinFreeInstances
}

func (u *kindUpgrader) wait(ctx context.Context, d time.Duration) error {
	if u.sleep != nil {
		return u.sleep(ctx, d)
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// shutdown stops every loop; later maybeStart calls do nothing.
func (u *kindUpgrader) shutdown() {
	u.mu.Lock()
	u.closed = true
	cancel := u.cancel
	u.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// maybeStart starts the upgrade loop for an item whose provisional winner was
// just saved or reopened. It returns at once and never blocks the caller; it
// starts nothing unless the winner is provisional, the open is a real play and
// the item is out of cooldown. When the plugin's worker is busy the item joins
// a bounded FIFO queue (one ask in flight per plugin, always).
func (u *kindUpgrader) maybeStart(ctx context.Context, r *KindResolver, rec pluginitems.KindRecord, lib core.Library, item core.KindItem, partIdx *int, winner core.PlayableSource) {
	if r == nil || r.items == nil || !winner.Provisional {
		return
	}
	if core.SpeculativeIndexerWork(ctx) || core.IsBackgroundCheck(ctx) {
		return
	}
	fk := flightKeyForItem(item.Ref, partIdx)
	now := u.clock()

	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return
	}
	if t, ok := u.last[fk]; ok && now.Sub(t) < kindUpgradeCooldown {
		return
	}
	if u.last == nil {
		u.last = make(map[resolveFlightKey]time.Time)
	}
	if len(u.last) >= kindUpgradeMaxTracked {
		for k, t := range u.last {
			if now.Sub(t) >= kindUpgradeCooldown {
				delete(u.last, k)
			}
		}
		if len(u.last) >= kindUpgradeMaxTracked {
			return
		}
	}
	if u.running[rec.PluginID] && !u.queueRoomLocked(rec.PluginID, fk) {
		return
	}
	if partIdx != nil {
		part := *partIdx
		partIdx = &part
	}
	// The ask carries the play's values but none of its marks: a press's
	// preparing wait and host-refused ids must not leak into the ask.
	base := context.WithoutCancel(ctx)
	base = context.WithValue(base, preparingWaitKey{}, nil)
	base = context.WithValue(base, hostRefusedKey{}, []string(nil))
	job := &upgradeJob{rec: rec, lib: lib, item: item, partIdx: partIdx, winner: winner, fk: fk, base: base, queued: now}

	if u.running[rec.PluginID] {
		if u.queue == nil {
			u.queue = make(map[string][]*upgradeJob)
		}
		u.queue[rec.PluginID] = append(u.queue[rec.PluginID], job)
		u.last[fk] = now
		return
	}
	r.flightMu.Lock()
	if r.flightClosed {
		r.flightMu.Unlock()
		return
	}
	r.flightWG.Add(1)
	r.flightMu.Unlock()

	if u.stop == nil {
		u.stop, u.cancel = context.WithCancel(context.Background())
	}
	if u.running == nil {
		u.running = make(map[string]bool)
	}
	u.running[rec.PluginID] = true
	u.last[fk] = now
	stop := u.stop
	go u.worker(stop, r, job)
}

// queueRoomLocked reports whether the plugin's queue can take the item: it
// is not full and does not hold the item already. u.mu is held.
func (u *kindUpgrader) queueRoomLocked(pluginID string, fk resolveFlightKey) bool {
	q := u.queue[pluginID]
	if len(q) >= kindUpgradeQueueCap {
		return false
	}
	for _, j := range q {
		if j.fk == fk {
			return false
		}
	}
	return true
}

// nextJob hands the worker the next queued item of the plugin, dropping the
// ones that waited too long. With nothing left (or after shutdown) it frees the
// plugin's worker slot and returns nil, in one step under the lock so a
// concurrent maybeStart either queues behind a live worker or starts a new one.
func (u *kindUpgrader) nextJob(stop context.Context, pluginID string) *upgradeJob {
	u.mu.Lock()
	defer u.mu.Unlock()
	now := u.clock()
	for stop.Err() == nil && len(u.queue[pluginID]) > 0 {
		j := u.queue[pluginID][0]
		u.queue[pluginID][0] = nil
		u.queue[pluginID] = u.queue[pluginID][1:]
		if now.Sub(j.queued) >= kindUpgradeQueueTTL {
			continue
		}
		u.last[j.fk] = now
		return j
	}
	delete(u.queue, pluginID)
	delete(u.running, pluginID)
	return nil
}

func (r *KindResolver) upgradeLog(msg string, args ...any) {
	if r != nil && r.log != nil {
		r.log.Debug(msg, args...)
	}
}

// worker runs the plugin's queued items one after another: exactly one ask is
// in flight per plugin.
func (u *kindUpgrader) worker(stop context.Context, r *KindResolver, job *upgradeJob) {
	defer r.flightWG.Done()
	for job != nil {
		u.runJob(stop, r, job)
		job = u.nextJob(stop, job.rec.PluginID)
	}
}

func (u *kindUpgrader) runJob(stop context.Context, r *KindResolver, job *upgradeJob) {
	start := u.clock()
	if u.wait(stop, kindUpgradeFirstDelay) != nil {
		return
	}
	var lead []core.PlayableSource
	asks := 0
	for asks < kindUpgradeMaxAsks && u.clock().Sub(start) < kindUpgradeTotal && stop.Err() == nil {
		// A press of this plugin is resolving, or the plugin's pool is
		// nearly full: do not compete with presses, and do not count the ask.
		if r.playFlightInFlight(job.rec.PluginID) || !u.poolRoom(r, job.rec.PluginID) {
			if u.wait(stop, kindUpgradeSkipWait) != nil {
				return
			}
			continue
		}
		asks++
		res, err := u.askOnce(stop, r, job)
		// A pending answer (an error, or a mixed reply with a fallback) is an
		// ask with no result, never a lead.
		if err == nil && res.pendingFallback == nil {
			cands := r.filterAndOrderCandidates(res.sources, job.item.Title, nil)
			if len(cands) > 0 && !cands[0].Provisional && !sameWinner(cands[0], job.winner, job.item.Title) {
				lead = res.sources
				break
			}
			if !anyProvisional(res.sources) {
				r.upgradeLog("kindresolver: upgrade ask settled, nothing to release", "item", job.item.Ref, "asks", asks)
				return
			}
		} else {
			r.upgradeLog("kindresolver: upgrade ask had no result", "item", job.item.Ref, "asks", asks, "err", err)
		}
		if asks < kindUpgradeMaxAsks && u.wait(stop, kindUpgradeGap) != nil {
			return
		}
	}
	if lead == nil {
		return
	}
	// A pending release must not hold the plugin's worker: it waits on its own.
	r.flightWG.Add(1)
	go func() {
		defer r.flightWG.Done()
		u.release(stop, r, job, lead)
	}()
}

func (u *kindUpgrader) askOnce(stop context.Context, r *KindResolver, job *upgradeJob) (kindResolveResult, error) {
	ctx := core.WithIndexerPurpose(job.base, core.IndexerPurposeOther)
	ctx = context.WithValue(ctx, resolveCallCapKey{}, kindUpgradeCallCap)
	ctx = context.WithValue(ctx, upgradeAskKey{}, true)
	ctx, cancel := context.WithTimeout(ctx, kindUpgradeCallCap)
	defer cancel()
	stopWatch := context.AfterFunc(stop, cancel)
	defer stopWatch()
	if u.ask != nil {
		return u.ask(ctx, r, job)
	}
	return r.resolveSourcesFlight(ctx, job.rec, job.lib, job.item, job.partIdx, "", nil, nil)
}

// release replaces the lossy winner with the answer's list once no playback
// session holds the part. Order matters: the winner row and the in-memory
// candidates go first, so storing the new list cannot keep the old winner.
func (u *kindUpgrader) release(stop context.Context, r *KindResolver, job *upgradeJob, sources []core.PlayableSource) {
	waitStart := u.clock()
	for r.partHeld(job.item, job.partIdx) {
		if u.clock().Sub(waitStart) >= kindUpgradeReleaseGiveUp {
			r.upgradeLog("kindresolver: lossy winner release gave up, a session still holds the part", "item", job.item.Ref)
			return
		}
		if u.wait(stop, kindUpgradeReleaseEvery) != nil {
			return
		}
	}
	if stop.Err() != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(job.base), kindUpgradeDBTimeout)
	defer cancel()
	// Another press saved a different winner meanwhile: leave it alone.
	if cur, found, _, err := r.items.GetPartResolutionForOpen(ctx, job.item.Ref, job.partIdx); err != nil ||
		(found && !sameWinner(cur, job.winner, job.item.Title)) {
		return
	}
	cands := r.filterAndOrderCandidates(sources, job.item.Title, nil)
	if len(cands) == 0 || cands[0].Provisional || sameWinner(cands[0], job.winner, job.item.Title) {
		// The answer went stale while a session held the part (its sources
		// expired). Drop the lossy winner and the cached list anyway, so the
		// next press asks the plugin instead of replaying the lossy copy.
		_ = r.items.InvalidatePartResolution(ctx, job.item.Ref, job.partIdx)
		r.deleteCandidates(job.fk)
		r.upgradeLog("kindresolver: lossy winner dropped, the upgrade answer expired", "item", job.item.Ref)
		return
	}
	title := job.item.Title
	_ = r.items.InvalidatePartResolution(ctx, job.item.Ref, job.partIdx)
	r.deleteCandidates(job.fk)
	r.storeCandidates(job.fk, sources)
	_ = r.items.SavePartCandidates(ctx, job.item.Ref, job.partIdx, sources,
		func(saved, cand core.PlayableSource) bool {
			return playableSourceRelease(saved, title).ID == playableSourceRelease(cand, title).ID
		})
	if r.log != nil {
		r.log.Info("kindresolver: lossy winner released for FLAC",
			"plugin", job.rec.PluginID,
			"item", job.item.Ref,
			"lead", logredact.Source(cands[0].ID),
		)
	}
}

// partHeld reports whether a playback session holds the item or its part. An
// item without a key cannot be checked and counts as held.
func (r *KindResolver) partHeld(item core.KindItem, partIdx *int) bool {
	if r.keyHeld == nil {
		return false
	}
	if item.Key == 0 {
		return true
	}
	if r.keyHeld(item.Key) {
		return true
	}
	if partIdx != nil {
		if pk, ok := core.PluginPartKey(item.Key, *partIdx); ok && r.keyHeld(pk) {
			return true
		}
	}
	return false
}

func anyProvisional(sources []core.PlayableSource) bool {
	for _, s := range sources {
		if s.Provisional {
			return true
		}
	}
	return false
}

// sameWinner reports whether two sources are the same release: equal
// non-empty ids, or equal release ids.
func sameWinner(a, b core.PlayableSource, title string) bool {
	if a.ID != "" && a.ID == b.ID {
		return true
	}
	ra, rb := playableSourceRelease(a, title).ID, playableSourceRelease(b, title).ID
	return ra != "" && ra == rb
}
