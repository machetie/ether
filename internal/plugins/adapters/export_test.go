package adapters

import (
	"context"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
)

// FirstOpenWait returns the current first-open facet/person expansion wait.
func FirstOpenWait() time.Duration {
	return firstOpenWait
}

// SetFirstOpenWait overrides how long a first open waits for a fill and
// returns a function that restores the previous value.
func SetFirstOpenWait(d time.Duration) (restore func()) {
	prev := firstOpenWait
	firstOpenWait = d
	return func() { firstOpenWait = prev }
}

// SetExpansionErrorCooldown overrides the failed-expansion cooldown for tests
// and returns a function that restores the previous value.
func SetExpansionErrorCooldown(d time.Duration) (restore func()) {
	prev := expansionErrorCooldown
	expansionErrorCooldown = d
	return func() { expansionErrorCooldown = prev }
}

// OpenReleaseSource opens a release-pattern source as a kind's byte
// pipeline does.
func (r *KindResolver) OpenReleaseSource(ctx context.Context, src core.PlayableSource) (core.MediaSource, error) {
	return r.openReleaseForSourceWithCategory(ctx, src, "", 0, nil)
}

// UpgradeAsk makes one background upgrade ask for the item the way the
// upgrade loop does and returns how many sources the answer had.
func (r *KindResolver) UpgradeAsk(ctx context.Context, viewer *core.Viewer, key core.RatingKey) (int, error) {
	item, lib, rec, err := r.loadAuthorized(ctx, viewer, key)
	if err != nil {
		return 0, err
	}
	part, _ := singlePartIndex(item)
	job := &upgradeJob{rec: rec, lib: lib, item: item, partIdx: part, base: ctx}
	res, err := r.upgrader.askOnce(ctx, r, job)
	return len(res.sources), err
}

// SetUpgradeSeams replaces the upgrade loop's sleep and the session-held
// check, so a test runs the loop without real waits.
func (r *KindResolver) SetUpgradeSeams(sleep func(context.Context, time.Duration) error, held func(core.RatingKey) bool) {
	r.upgrader.sleep = sleep
	r.keyHeld = held
}

// WaitUpgrades blocks until every upgrade loop has ended.
func (r *KindResolver) WaitUpgrades() { r.flightWG.Wait() }
