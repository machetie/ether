package adapters

import (
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/kindstream"
)

const (
	// refusedTTL is how long the host remembers which sources of an item it
	// refused with kindstream.ErrPluginAnswer.
	refusedTTL = 10 * time.Minute
	// refusedMaxIDs bounds the remembered ids per item (newest kept).
	refusedMaxIDs = 8
	// Refusal memory must also bound the bytes retained from plugin replies.
	refusedMaxIDBytes = 4096
	// refusedMaxKeys bounds the remembered items.
	refusedMaxKeys = 4096

	// refusedReaskMinLeft is the time that must remain on the caller's
	// deadline after the re-ask is capped: it is the reserve for opening the
	// replacement copy (a first open of a copy takes 1.5-3 s live).
	refusedReaskMinLeft = 4 * time.Second
	// refusedReaskMaxWait caps the re-ask's own wait on the plugin. A plugin
	// that does not answer in this time is left to finish in the background
	// and the original error is returned; the memory still helps the next
	// press.
	refusedReaskMaxWait = 3 * time.Second
	// refusedReaskMinWait is the shortest re-ask worth making.
	refusedReaskMinWait = 500 * time.Millisecond
	// refusedReaskMaxElapsed applies when the call has no deadline: re-ask
	// only if the open has been running for less than this. Plexamp gives up
	// on a track at about 11 s, and the re-ask plus the new open need about
	// refusedReaskMaxWait + 3 s.
	refusedReaskMaxElapsed = 5 * time.Second
)

type refusedEntry struct {
	ids []string
	at  time.Time
}

// refusedSources remembers, per item, the source ids the host refused with
// kindstream.ErrPluginAnswer, so the next open can tell the plugin to leave
// them out. The zero value is ready to use.
type refusedSources struct {
	mu sync.Mutex
	m  map[string]refusedEntry
}

func refusedKey(ref core.ItemRef, partIdx *int) string {
	part := -1
	if partIdx != nil {
		part = *partIdx
	}
	return string(ref) + "\x00" + strconv.Itoa(part)
}

// note adds ids to the entry for key (de-duplicated, newest kept, at most
// refusedMaxIDs) and refreshes its timestamp.
func (s *refusedSources) note(key string, ids []string, now time.Time) {
	if s == nil || len(ids) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.m == nil {
		s.m = make(map[string]refusedEntry)
	}
	var merged []string
	if e, ok := s.m[key]; ok && now.Sub(e.at) < refusedTTL {
		merged = slices.Clone(e.ids)
	}
	for _, id := range ids {
		if id == "" || len(id) > refusedMaxIDBytes {
			continue
		}
		// Move an id that is noted again to the newest position.
		merged = slices.DeleteFunc(merged, func(have string) bool { return have == id })
		merged = append(merged, id)
	}
	if len(merged) == 0 {
		return
	}
	if len(merged) > refusedMaxIDs {
		merged = slices.Clone(merged[len(merged)-refusedMaxIDs:])
	}
	if _, exists := s.m[key]; !exists && len(s.m) >= refusedMaxKeys {
		s.evictLocked(now)
	}
	s.m[key] = refusedEntry{ids: merged, at: now}
}

// evictLocked frees room for one more key: expired entries first, then the
// oldest.
func (s *refusedSources) evictLocked(now time.Time) {
	for k, e := range s.m {
		if now.Sub(e.at) >= refusedTTL {
			delete(s.m, k)
		}
	}
	if len(s.m) < refusedMaxKeys {
		return
	}
	oldestKey, oldestAt, found := "", time.Time{}, false
	for k, e := range s.m {
		if !found || e.at.Before(oldestAt) {
			oldestKey, oldestAt, found = k, e.at, true
		}
	}
	if found {
		delete(s.m, oldestKey)
	}
}

// get returns a copy of the live ids for key, oldest first.
func (s *refusedSources) get(key string, now time.Time) []string {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.m[key]
	if !ok {
		return nil
	}
	if now.Sub(e.at) >= refusedTTL {
		delete(s.m, key)
		return nil
	}
	return slices.Clone(e.ids)
}

// refusedNow is the clock used for the refusal memory.
func (r *KindResolver) refusedNow() time.Time {
	if r != nil && r.now != nil {
		return r.now()
	}
	return time.Now()
}

// mergeExclude returns a new slice holding base followed by the ids in extra
// that base does not already hold. Neither input is modified.
func mergeExclude(base, extra []string) []string {
	if len(extra) == 0 {
		return base
	}
	out := make([]string, 0, len(base)+len(extra))
	out = append(out, base...)
	for _, id := range extra {
		if id != "" && !slices.Contains(out, id) {
			out = append(out, id)
		}
	}
	return out
}

// refusedAttemptIDs returns the exclude ids (release id and source id, the
// two forms filterAndOrderCandidates matches) of every failed attempt whose
// error is a plugin-answer refusal.
func refusedAttemptIDs(attempts []kindstream.SourceFailure, defaultTitle string) []string {
	var ids []string
	for _, a := range attempts {
		if !a.PluginAnswer() {
			continue
		}
		ids = mergeExclude(ids, []string{playableSourceRelease(a.Source, defaultTitle).ID, a.Source.ID})
	}
	return ids
}

// refusedReaskWait returns how long a same-press re-ask may wait for the
// plugin, or 0 when the press has too little time left. started is when the
// open began.
func refusedReaskWait(remaining time.Duration, hasDeadline bool, elapsed time.Duration) time.Duration {
	if !hasDeadline {
		if elapsed < refusedReaskMaxElapsed {
			return refusedReaskMaxWait
		}
		return 0
	}
	wait := min(refusedReaskMaxWait, remaining-refusedReaskMinLeft)
	if wait < refusedReaskMinWait {
		return 0
	}
	return wait
}

func (r *KindResolver) noteRefused(item core.KindItem, partIdx *int, src core.PlayableSource, err error) {
	if kindstream.IsPluginRefusal(err) {
		r.refused.note(refusedKey(item.Ref, partIdx), []string{playableSourceRelease(src, item.Title).ID, src.ID}, r.refusedNow())
	}
}

func sourceExcluded(src core.PlayableSource, title string, exclude []string) bool {
	return len(exclude) > 0 && ((src.ID != "" && slices.Contains(exclude, src.ID)) || slices.Contains(exclude, playableSourceRelease(src, title).ID))
}
