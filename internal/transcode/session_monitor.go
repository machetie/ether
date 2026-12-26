package transcode

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/logredact"
)

var missingFilterRE = regexp.MustCompile(`(?i)(?:no such filter:\s*['"]?([a-z0-9_]+)|filter ['"]([a-z0-9_]+)['"] not found)`)

const (
	// maxSessionFailures is the hard ceiling on failed ffmpeg runs in a
	// non-live session across all fallbacks, retries, skips, and swaps.
	// Normal seeks, rung switches, and throttle stops (r.stopped or err == nil)
	// do not count.
	maxSessionFailures = 16

	// maxSegmentFailures caps failed ffmpeg runs targeting the same segment
	// across a non-live session (retries + swaps). Fits initial + retry +
	// hardware fallback + multiple alternate releases and matches the 8-run
	// header restart budget.
	maxSegmentFailures = 8

	// maxDamagedSkipsIncident caps consecutive corrupt segments skipped in
	// one mid-stream damaged range before giving up (~12s for 4s segments).
	maxDamagedSkipsIncident = 3

	// maxDamagedSkipsSession caps total damaged segments skipped across one
	// session's lifetime.
	maxDamagedSkipsSession = 6

	retryBackoffBase = 200 * time.Millisecond
	retryBackoffMax  = 5 * time.Second
)

func retryBackoff(attempt int, base, maxDelay time.Duration) time.Duration {
	if base <= 0 {
		return 0
	}
	if maxDelay < base {
		maxDelay = base
	}
	if attempt <= 0 {
		attempt = 1
	}
	d := base
	for i := 1; i < attempt && d < maxDelay; i++ {
		d *= 2
	}
	if d > maxDelay {
		d = maxDelay
	}
	return d
}

func (s *Session) retryBackoffLocked(attempt int) time.Duration {
	base, maxDelay := retryBackoffBase, retryBackoffMax
	if s.m != nil {
		if s.m.opts.retryBackoffBase > 0 {
			base = s.m.opts.retryBackoffBase
		}
		if s.m.opts.retryBackoffMax > 0 {
			maxDelay = s.m.opts.retryBackoffMax
		}
	}
	return retryBackoff(attempt, base, maxDelay)
}

func (s *Session) clientGoneLocked(now time.Time) bool {
	activity := s.activitySnapshot(now)
	if s.closed || activity.stopped {
		return true
	}
	if s.m != nil && s.m.opts.idleTimeout > 0 {
		if activity.idle >= s.m.opts.idleTimeout && activity.canExpire(now) {
			return true
		}
	}
	return false
}

// encoderRetiringLocked reports that the session's encoder lifetime has been
// sealed for retirement, which may happen before advance sets s.closed.
func (s *Session) encoderRetiringLocked() bool {
	if s.encoder == nil {
		return false
	}
	select {
	case <-s.encoder.cancel:
		return true
	default:
		return false
	}
}

func (s *Session) retireSessionAsync() {
	if s.encoder != nil {
		s.encoder.seal()
	}
}

// looksLikeCorruptInput reports decoder/demuxer bitstream corruption errors
// that may be localized to a damaged segment range, excluding transport or
// source-outage failures (HTTP 404/5xx, EOF, timeouts, missing files).
func looksLikeCorruptInput(stderr string, err error) bool {
	s := strings.ToLower(stderr)
	if err != nil {
		s += "\n" + strings.ToLower(err.Error())
	}
	for _, needle := range []string{
		"invalid nal unit size",
		"error splitting the input into nal units",
		"invalid data found when processing input",
		"no cluster timestamp in",
		"corrupt decoded frame",
		"corrupted macroblock",
		"corrupt input packet",
		"non-existing pps",
		"non-existing sps",
		"decode_slice_header error",
		"error while decoding mb",
	} {
		if strings.Contains(s, needle) {
			return true
		}
	}
	return false
}

// watch polls a run's output for finished segments until ffmpeg exits.
func (s *Session) watch(r *run, stderr *lineWriter) {
	defer func() {
		s.mu.Lock()
		unusedStop := r.stopWork
		r.stopWork = nil
		s.mu.Unlock()
		unusedStop.finish()
		r.watchWork.finish()
	}()
	defer s.watchers.Done()
	// A new run's first segment is what its player waits for (session start
	// and seeks that start a new run): poll fast until it is published, until
	// the run is openingPollWindow old, while the run is the session's
	// current one and is not suspended. Everything else polls at the regular
	// interval.
	slow := s.m.opts.pollInterval
	fast := min(slow, openingPollInterval)
	// Give the watcher a full opening poll window even if publishing the
	// launched run took time to regain the session lock.
	boostEnd := time.Now().Add(openingPollWindow)
	s.mu.Lock()
	interval := s.openingPollLocked(r, boostEnd, fast, slow)
	s.mu.Unlock()
	t := time.NewTicker(interval)
	defer t.Stop()
	playlist := filepath.Join(r.spec.Dir, r.spec.Playlist)
	// Failure wrappers replace proc under the session lock, but retain the
	// original process's completion channel for this run's whole lifetime.
	s.mu.Lock()
	done := r.proc.Done()
	s.mu.Unlock()
	var watchdog runWatchdog
	var decodeReady <-chan struct{}
	if r.decodeCorruption != nil {
		decodeReady = r.decodeCorruption.ready
	}
	containDecode := func() {
		s.mu.Lock()
		kill := s.fallbackDecodeLocked(r, corruptDecodeFallback, r.decodeCorruption.line)
		proc := r.proc
		s.mu.Unlock()
		if kill {
			proc.Stop()
		}
	}
	collect := func(exited bool) {
		if r.previewTap != nil && r.previewTap.collect(exited) {
			r.previewTap = nil
		}
		switch {
		case r.dash != nil:
			s.collectTextSubtitles(r)
			s.collectDASH(r, exited)
		case r.chunks != nil:
			s.collectChunks(r, exited)
		default:
			s.poll(r, playlist, exited)
		}
	}
	for {
		select {
		case <-decodeReady:
			decodeReady = nil
			containDecode()
		case <-done:
			stderr.Flush()
			if decodeReady != nil && r.decodeCorruption.trigger() != "" {
				containDecode()
			}
			if r.releaseArchiveInput != nil {
				r.releaseArchiveInput()
			}
			if r.decodeFallback == "" {
				collect(true)
			} else if r.previewTap != nil {
				r.previewTap.finish(nil)
				s.removals.remove(r.previewTap.path)
			}
			// Only the watch goroutine reads parser state. Publish EOF
			// readiness after the final tee collection.
			s.mu.Lock()
			if len(r.textSubtitles) > 0 {
				r.textSubtitleEOF = make(map[int]bool, len(r.textSubtitles))
				for index, state := range r.textSubtitles {
					r.textSubtitleEOF[index] = state.drained
				}
			}
			s.mu.Unlock()
			s.finish(r)
			s.mu.Lock()
			obsolete := s.cur != r
			s.mu.Unlock()
			if obsolete {
				for _, path := range r.spec.TextSubtitlePaths {
					s.removals.remove(path)
				}
			}
			if obsolete && r.spec.SoftSubtitlePath != "" {
				s.removals.remove(r.spec.SoftSubtitlePath)
			}
			r.removeMuxOutput()
			return
		case <-t.C:
			if decodeReady != nil && r.decodeCorruption.trigger() != "" {
				decodeReady = nil
				containDecode()
			}
			if r.decodeFallback != "" {
				continue
			}
			collect(false)
			s.mu.Lock()
			s.advanceHandoffLocked(r)
			s.observeEncodeSpeedLocked(r)
			if warm := s.adjacentWarm; warm != nil && warm.run == r && r.maxDone >= warm.through && !r.paused && r.proc.Pause() == nil {
				r.paused = true
			}
			if s.cur == r && !s.retireIdleAdaptiveRunLocked(s.m.now()) {
				s.throttleLocked()
			}
			next := s.openingPollLocked(r, boostEnd, fast, slow)
			s.mu.Unlock()
			if next != interval {
				interval = next
				t.Reset(interval)
			}
			watchdog.check(s, r)
			if s.traceOn() {
				s.mu.Lock()
				s.traceBufferLocked(r)
				s.mu.Unlock()
			}
			s.removals.retry()
		}
	}
}

// openingPollInterval is how often a new run's output is checked until its
// first segment is published. At the regular interval a finished segment
// waits half of it, on average, before its player hears of it.
const openingPollInterval = 20 * time.Millisecond

// openingPollWindow bounds the fast polling of a run whose first segment does
// not come (a slow encode or a stalled input).
const openingPollWindow = 2 * time.Second

// openingPollLocked returns the watcher's next poll interval: fast while the
// session's current, running run has not published a segment and the window
// has not ended, else slow.
func (s *Session) openingPollLocked(r *run, end time.Time, fast, slow time.Duration) time.Duration {
	if r.produced == 0 && !r.paused && (s.cur == r || s.adjacentWarm != nil && s.adjacentWarm.run == r) && time.Now().Before(end) {
		return fast
	}
	return slow
}

func (r *run) removeMuxOutput() {
	if r.dash != nil {
		_ = os.RemoveAll(r.dash.dir)
	}
	if r.chunks != nil {
		_ = os.RemoveAll(r.chunks.dir)
	}
}

const adaptiveRungIdle = 30 * time.Second

func (s *Session) retireIdleAdaptiveRunLocked(now time.Time) bool {
	if !s.adaptiveHLS || s.fixedVelaQuality() || s.cur == nil || s.cur.finished || len(s.inflight) > 0 || s.adaptiveInitRequests > 0 ||
		now.Sub(s.adaptiveLastRequest) < adaptiveRungIdle {
		return false
	}
	s.stopRunForLocked("adaptive rendition idle")
	s.resumeAt = -1
	return true
}

func (s *Session) poll(r *run, playlist string, exited bool) {
	p, err := r.readPlaylist(playlist, exited)
	// Read cues after the video playlist snapshot and before publishing
	// its segments to requests waiting on the same window.
	s.collectTextSubtitles(r)
	if err != nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.canPollLocked(r) {
		return
	}
	if s.measuredArchive && !r.archivePrepared && len(p.entries) > 0 {
		var openingErr error
		if !s.withPollDiskLocked(r, func() {
			openingErr = trimArchiveAudio(filepath.Join(r.spec.Dir, p.entries[0].name))
		}) {
			return
		}
		r.archivePrepared = true
		if openingErr != nil {
			s.failRunOutputLocked(r, fmt.Errorf("transcode: prepare archive opening: %w", openingErr))
			return
		}
	}
	changed := false
	t := r.track
	if t < 0 || t >= len(s.done) {
		t = 0
	}
	// ffmpeg writes increasing segment numbers, including in rolling playlists.
	next := max(r.pollNext, r.startSeg)
	if r.produced > 0 {
		next = max(next, r.maxDone+1)
	}
	for i := sort.SearchInts(p.segments, next); i < len(p.segments); i++ {
		n := p.segments[i]
		if r.spec.RelayCopyChunks {
			// The segment muxer lists its cut before closing the file.
			// The following cut or process exit fences its final write.
			if !exited && i == len(p.segments)-1 {
				if _, err := os.Stat(s.trackSegPath(t, n+1)); err != nil {
					break
				}
			}
			if !r.relayCopyInitReady {
				var err error
				if !s.withPollDiskLocked(r, func() {
					err = extractRelayCopyInit(s.trackSegPath(t, n), filepath.Join(r.spec.Dir, r.spec.InitName))
				}) {
					return
				}
				if err != nil {
					s.failRunOutputLocked(r, err)
					break
				}
				r.relayCopyInitReady = true
			}
		}
		if r.spec.LiveKeyframeOpening && n != r.next() {
			// A large connect burst can advance the private rolling
			// playlist before the collector sees all its entries. Retry
			// with the normal open-ended muxer instead of publishing a hole.
			s.failRunOutputLocked(r, fmt.Errorf("transcode: missed live segment %d before %d", r.next(), n))
			break
		}
		if ready, err := s.initCodecConfigLocked(r, exited); err != nil {
			s.failRunOutputLocked(r, err)
			break
		} else if !ready {
			break // its segments wait with it
		}
		if s.total > 0 && n >= s.total+hlsTailOverflow {
			r.pollNext = n + 1
			continue // past any plausible trailing sliver
		}
		path := s.trackSegPath(t, n)
		if r.planEnd > 0 && n >= r.planEnd {
			// Produced past this run's mode boundary before we could stop
			// it: drop the segment, the next run redoes it in its mode.
			if !s.withPollDiskLocked(r, func() { _ = os.Remove(path) }) {
				return
			}
			r.pollNext = n + 1
			continue
		}
		// ffmpeg can advertise a zero-byte HLS segment after seeking beyond
		// a truncated input, yet exit successfully. Never publish it as media:
		// treat the run as failed so playback can retry or select another source.
		var size int64 = -1
		if !s.withPollDiskLocked(r, func() {
			if st, err := os.Stat(path); err == nil {
				size = st.Size()
				if size == 0 {
					_ = os.Remove(path)
				}
			}
		}) {
			return
		}
		if size == 0 {
			s.failRunOutputLocked(r, fmt.Errorf("transcode: segment %d is empty", n))
			break
		}
		if r.spec.Decision.VideoCopy && r.spec.Decision.ConvertDolbyVision {
			var convertErr error
			if !s.withPollDiskLocked(r, func() {
				convertErr = s.convertDVSegment(r, path)
				if convertErr == nil {
					if st, err := os.Stat(path); err == nil {
						size = st.Size()
					}
				}
			}) {
				return
			}
			if convertErr != nil {
				s.failRunOutputLocked(r, convertErr)
				break
			}
		}
		if s.liveInput && s.total == 0 && !s.isDASH() {
			d := time.Duration(0)
			if i < len(p.entries) {
				d = p.entries[i].dur
			}
			if err := s.validateLiveDurationLocked(n, d); err != nil {
				if !s.withPollDiskLocked(r, func() { _ = os.Remove(path) }) {
					return
				}
				s.failRunOutputLocked(r, err)
				break
			}
		}
		var archiveDuration time.Duration
		if s.measuredArchive {
			archiveDuration = p.entries[i].dur
			if n != len(s.archiveEnds) {
				s.failRunOutputLocked(r, fmt.Errorf("transcode: missing archive segment before %d", n))
				break
			}
			if s.liveTarget == 0 {
				// Include every IDR cut that is already on disk when
				// establishing the immutable EVENT target duration.
				var longest time.Duration
				for _, entry := range p.entries {
					longest = max(longest, entry.dur)
				}
				s.establishLiveTargetLocked(longest)
			}
			if archiveDuration <= 0 || archiveDuration > s.liveTarget {
				s.failRunOutputLocked(r, fmt.Errorf("transcode: archive segment %d duration %s outside target %s", n, archiveDuration, s.liveTarget))
				break
			}
			var restoreErr error
			if !s.withPollDiskLocked(r, func() {
				restoreErr = restoreArchiveSEI(path)
				if st, err := os.Stat(path); err == nil {
					size = st.Size()
				}
			}) {
				return
			}
			if restoreErr != nil {
				s.failRunOutputLocked(r, fmt.Errorf("transcode: restore archive segment %d SEI: %w", n, restoreErr))
				break
			}
		}
		if s.heldToClock(r) {
			err := s.moveOntoRetainedLocked(r, t, path)
			if err == nil {
				err = s.noteInitLocked(r, t)
			}
			if err != nil {
				if !s.withPollDiskLocked(r, func() { _ = os.Remove(path) }) {
					return
				}
				s.failRunOutputLocked(r, fmt.Errorf("transcode: segment %d on the retained clock: %w", n, err))
				break
			}
		} else {
			_ = s.noteInitLocked(r, t)
		}
		if r.produced == 0 {
			s.noteFirstFragmentLocked(r, t, n, path)
			s.log.Info("first segment ready", "run", r.seq, "segment", n, "after", time.Since(r.started))
		}
		s.preparationLocked("first-segment", t)
		r.produced++
		r.maxDone = n
		r.pollNext = n + 1
		s.done[t][n] = true
		delete(s.velaAliases, [2]int{t, n})
		if s.measuredArchive {
			if n > 0 {
				archiveDuration += s.archiveEnds[n-1]
			}
			s.archiveEnds = append(s.archiveEnds, archiveDuration)
		}
		if s.liveInput && i < len(p.entries) {
			s.noteLiveDurationLocked(t, n, p.entries[i].dur)
		}
		// Retained-clock edits replace bytes without changing segment size.
		if t == 0 && size >= 0 {
			if s.segSizes == nil {
				s.segSizes = map[int]int64{}
			}
			s.segSizes[n] = size
		}
		changed = true
	}
	if changed {
		s.progressedLocked(r)
	}
}

func (s *Session) canPollLocked(r *run) bool {
	return !s.closed && (!r.stopped || s.cur == r) && (r.edits == nil || !r.edits.failed)
}

// A stopped run may share output paths with its replacement. Reaping waits
// for this disk operation before the next encoder can reuse those paths.
func (s *Session) withPollDiskLocked(r *run, work func()) bool {
	done := make(chan struct{})
	r.pollDisk = done
	s.mu.Unlock()
	work()
	close(done)
	s.mu.Lock()
	r.pollDisk = nil
	return s.canPollLocked(r)
}

// noteInitLocked publishes run r's init segment (fMP4 init or Matroska
// header) as track t's once ffmpeg has written it.
// For fMP4, publish only after the run has a compatible or a new clock.
func (s *Session) noteInitLocked(r *run, t int) error {
	if !hasInitSegment(s.container) {
		return nil
	}
	if _, err := os.Stat(filepath.Join(r.spec.Dir, r.spec.InitName)); err != nil {
		return nil
	}
	rel, err := filepath.Rel(s.dir, filepath.Join(r.spec.Dir, r.spec.InitName))
	if err != nil {
		return nil
	}
	if err := s.holdInitEditsLocked(r, t, rel); err != nil {
		return err
	}
	if r.edits != nil && (len(r.edits.absent) > 0 || r.edits.keepInit) {
		return nil // partial track init cannot replace the retained init
	}
	for len(s.initFiles) <= t {
		s.initFiles = append(s.initFiles, "")
	}
	s.noteOutputCodecsLocked(t, filepath.Join(s.dir, rel))
	s.noteProfile7HDR10CodecsLocked(t)
	s.preparationLocked("init-segment", t)
	s.initFiles[t] = rel
	if t == 0 {
		s.initFile = rel
	}
	if t == 0 && s.container == ContainerFMP4 && !s.fmp4TrackKnown {
		if b, err := os.ReadFile(filepath.Join(s.dir, rel)); err == nil {
			if tracks, err := parseInitTracks(b); err == nil {
				v := trackInit{}
				for _, tr := range tracks {
					if tr.Handler == "vide" {
						v = tr
						break
					}
					if v.TrackID == 0 {
						v = tr
					}
				}
				if v.TrackID != 0 && v.Timescale != 0 {
					s.fmp4VideoTrack = emptyFMP4Tracks{TrackID: v.TrackID, Timescale: v.Timescale}
					s.fmp4TrackKnown = true
				}
			}
		}
	}
	return nil
}

// noteSegSizeLocked records a primary-track segment's size (governor).
func (s *Session) noteSegSizeLocked(n int, path string) {
	if s.segSizes == nil {
		s.segSizes = map[int]int64{}
	}
	if st, err := os.Stat(path); err == nil {
		s.segSizes[n] = st.Size()
	}
}

// progressedLocked reacts to run r finishing segments: failure counters,
// the governor, chaining at a plan mode boundary, throttling, waiters.
func (s *Session) progressedLocked(r *run) {
	s.advanceHandoffLocked(r)
	if s.cur != r {
		if warm := s.adjacentWarm; warm != nil && warm.run == r && r.produced > 0 && !r.started.IsZero() {
			// Sample on publication so time spent parked at the warm limit
			// does not dilute the rate while the encoder is idle.
			if elapsed := time.Since(r.started).Seconds(); elapsed > 0 {
				warm.segmentsPerSecond = float64(r.produced) / elapsed
			}
		}
		s.broadcastLocked()
		return
	}
	if r.produced > 0 && s.cur == r {
		if r.rtx && r.rtxConfirmed.Load() {
			s.decision.Enhancement.State = "running"
			s.decision.Enhancement.Reason = "NVEncC NGX VSR produced enhanced segments"
		}
		s.failures = 0
		s.damagedStreak = 0
		s.failErr = nil
		s.headerFallbackPending = ""
		s.headerCopyDecision = nil
		s.headerCopyFailure = nil
	}
	s.maybeGovernLocked()
	s.chainOrHoldLocked(r)
	s.throttleLocked()
	if !s.velaRungSwitch && s.adaptiveHLS && s.cur == r && s.deliveredCount > 0 && s.deliveredTrack == r.track {
		s.warmAdaptiveOpeningLocked(r.track, s.deliveredSeg)
	}

	s.broadcastLocked()
}

// chainOrHoldLocked starts the next plan run when this one has reached its
// mode boundary and the client is close enough to need it. A forced-key
// cap (maxForcedKeySegments) is the same kind of boundary: reaching it
// while the player is still minutes behind must not start that far run or
// the encoder head becomes the only window left on disk.
// traceBufferLocked also runs while no segment completes, exposing stalls and pauses.
func (s *Session) traceBufferLocked(r *run) {
	if s.traceOn() && s.cur == r && time.Since(r.traceBufferAt) >= time.Second {
		r.traceBufferAt = time.Now()
		r.progressMu.Lock()
		p := r.progress
		r.progressMu.Unlock()
		readyLead := time.Duration(0)
		if r.produced > 0 {
			readyLead = max(0, s.segStart(r.maxDone+1)-s.segStart(s.lastReq))
		}
		s.log.Debug("encoder buffer trace", "run", r.seq, "track", r.track, "playheadSegment", s.lastReq,
			"maxDone", r.maxDone, "readyLeadSeconds", readyLead.Seconds(), "paused", r.paused,
			"wallSeconds", time.Since(r.started).Seconds(), "runStartSeconds", r.spec.Start.Seconds(),
			"outTimeSeconds", p.OutTime.Seconds(), "frame", p.Frame, "speed", p.Speed, "fps", p.FPS)
	}
}

func (s *Session) chainOrHoldLocked(r *run) {
	if !s.boundaryReadyLocked(r) {
		return
	}
	next := r.planEnd
	if !s.clientNearLocked(next) {
		s.log.Info("transcode run reached its segment cap ahead of the player", "segment", next, "playhead", s.lastReq)
		s.stopRunForLocked("segment cap ahead of player")
		s.resumeAt = next
		return
	}
	s.log.Debug("plan mode boundary; chaining run", "segment", next, "fromMode", r.mode, "playhead", s.lastReq)
	if err := s.startRunForLocked(next, false, "plan boundary"); err != nil {
		s.log.Warn("chain run at mode boundary", "segment", next, "err", err)
	}
}

// boundaryReadyLocked reports that run r filled up to its plan boundary
// and another run is what produces the following segment.
// emptyRestartCap is how many consecutive ffmpeg starts that publish
// nothing are allowed before the session stops looping. The first is
// the GOP-boundary hole (seek landed on the previous keyframe); the
// second is a real short file or a dead source window.
const emptyRestartCap = 2

// pastReplacementEndLocked reports that segment n starts at or after the end
// of a source that replaced the original one. The segment list keeps the
// length of the original, so a shorter replacement leaves segments at the end
// that no run can produce.
func (s *Session) pastReplacementEndLocked(n int) bool {
	return s.pastReplacementLengthLocked(n) && !s.info.Estimated && !s.info.DurationEstimated
}

// pastReplacementLengthLocked is pastReplacementEndLocked for any stated
// length. An estimate can be too short, so on its own it never ends a title.
func (s *Session) pastReplacementLengthLocked(n int) bool {
	return s.replacementInput && !s.liveInput && !s.measuredMKV && !s.measuredArchive &&
		n > 0 && s.info.Duration > 0 && s.segStart(n) >= s.info.Duration
}

// replacementEndSegLocked returns the last segment before n that starts
// inside the replacement source.
func (s *Session) replacementEndSegLocked(n int) int {
	for n--; s.pastReplacementEndLocked(n); n-- {
	}
	return n
}

func (s *Session) handleEmptyRestartLocked(r *run) {
	log := s.log.With("run", r.seq)
	s.emptyRuns++
	s.emptyAt = r.startSeg
	next := r.startSeg + 1
	if s.emptyRuns >= emptyRestartCap {
		if s.lastReal >= 0 {
			s.endSeg = s.lastReal
		} else {
			s.endSeg = r.startSeg - 1
		}
		log.Info("ffmpeg finished", "lastSegment", s.endSeg, "emptyRestarts", s.emptyRuns, "reason", "empty restart cap: run produced no new segment")
		return
	}
	aliased := s.publishBoundaryAliasLocked(r.startSeg)
	if aliased {
		log.Info("transcode restart produced no new segment; serving previous GOP and advancing", "segment", r.startSeg, "next", next, "emptyRestarts", s.emptyRuns)
	} else {
		log.Info("transcode restart produced no new segment; advancing", "segment", r.startSeg, "next", next, "emptyRestarts", s.emptyRuns)
	}
	if s.total > 0 && next >= s.total {
		if s.lastReal >= 0 {
			s.endSeg = s.lastReal
		} else {
			s.endSeg = r.startSeg - 1
		}
		log.Info("ffmpeg finished", "lastSegment", s.endSeg)
		return
	}
	if s.clientNearLocked(next) {
		if err := s.startRunForLocked(next, false, "empty restart advance"); err != nil {
			s.failErr = err
		}
		return
	}
	s.resumeAt = next
}

func (s *Session) publishBoundaryAliasLocked(n int) bool {
	t := 0
	if t >= len(s.done) || n <= 0 || !s.done[t][n-1] {
		return false
	}
	if s.done[t][n] {
		return true
	}
	if s.fmp4Inits[clockScope{t, n}].reset {
		return false
	}
	dst := s.trackSegPath(t, n)
	if s.container == ContainerMatroska {
		if os.WriteFile(dst, s.emptyFragmentLocked(t, n), 0o644) != nil {
			return false
		}
	} else if s.container == ContainerFMP4 && !s.isDASH() {
		if os.WriteFile(dst, s.emptyFragmentLocked(t, n), 0o644) != nil {
			return false
		}
	} else if linkOrCopy(s.trackSegPath(t, n-1), dst) != nil {
		return false
	}
	s.done[t][n] = true
	s.noteVelaAliasLocked(t, n)
	return true
}

func (s *Session) boundaryReadyLocked(r *run) bool {
	return s.cur == r && r.planEnd > 0 && r.maxDone >= r.planEnd-1 && (s.total == 0 || r.planEnd < s.total) && s.endSeg < 0
}

// clientNearLocked reports that the player is close enough to seg that the
// next run has to be producing it. With throttling disabled the encoder is
// allowed to run the whole title, and the boundary chains as before.
func (s *Session) clientNearLocked(seg int) bool {
	if s.m == nil || s.m.opts.maxAhead <= 0 || s.segDur <= 0 {
		return true
	}
	return seg-s.encoderPlayheadLocked() <= s.leadLimitLocked(s.wantTrack)
}

// removeFailedRungLocked keeps serving the other advertised variants. A
// session with only one viable variant still uses normal source recovery.
func (s *Session) removeFailedRungLocked(track int) bool {
	if s.failedRungs == nil {
		s.failedRungs = make(map[int]bool)
	}
	s.failedRungs[track] = true
	rungs, _ := s.adaptiveRungsLocked()
	if len(rungs) > 0 {
		return true
	}
	delete(s.failedRungs, track)
	return false
}

func (s *Session) rejectRungRouteLocked(track int, route hardwareRoute) {
	if s.failedRungRoutes == nil {
		s.failedRungRoutes = make(map[int]map[hardwareRoute]bool)
	}
	failed := s.failedRungRoutes[track]
	if failed == nil {
		failed = make(map[hardwareRoute]bool)
		s.failedRungRoutes[track] = failed
	}
	failed[route] = true
}

func (s *Session) deferVAAPIRungLocked(r *run, reason string, err error) bool {
	encoder, hw := r.spec.videoEncoder()
	if s.liveInput || !hw || r.spec.Accel.Name != AccelVAAPI {
		return false
	}
	if s.vaapiRungRetry == nil {
		s.vaapiRungRetry = make(map[int]map[hardwareRoute]time.Time)
	}
	retries := s.vaapiRungRetry[r.track]
	if retries == nil {
		retries = make(map[hardwareRoute]time.Time)
		s.vaapiRungRetry[r.track] = retries
	}
	route := routeFor(r.spec.Accel)
	now := s.m.now()
	if !now.Before(retries[route]) {
		retries[route] = now.Add(30 * time.Second)
		s.log.Warn("Temporarily using another video encoder", "reason", reason,
			"err", logredact.SourceError(err), "stderr", tail(logredact.Source(r.stderr.String()), 1500),
			"encoder", encoder, "device", r.spec.Accel.Device, "track", r.track, "segment", r.startSeg, "run", r.seq)
	}
	return true
}

func (s *Session) recoverRungOpeningLocked(r *run, err error) bool {
	stderr := logredact.Source(r.stderr.String())
	enc, hw := r.spec.videoEncoder()
	var targetErr *liveTargetError
	if r.decodeFallback != "" || errors.As(err, &targetErr) || outputWriteFailure(stderr) || r.rtx ||
		looksLikeCorruptInput(stderr, err) || decodeInitFailure(stderr, r.spec) || deterministicHeaderFailure(stderr) ||
		r.hardwareInit.vaapiMapFailed(stderr) {
		return false // Let the existing specialized recovery handle the failure.
	}
	ownsDemand := s.cur == r && s.wantTrack == r.track && !s.clientGoneLocked(time.Now())
	if r.reason == "prime opening" && len(s.inflight) == 0 && s.adaptiveInitRequests == 0 {
		ownsDemand = false
	}
	if !hw || r.spec.Accel.Name != AccelVAAPI {
		// The session logger also writes this warning to the viewing history.
		s.log.Warn("Video quality produced no segments", "err", logredact.SourceError(err),
			"stderr", tail(stderr, 1500), "encoder", enc, "track", r.track, "segment", r.startSeg, "run", r.seq)
	}
	if hw && !s.forceCPU {
		if !s.deferVAAPIRungLocked(r, "VAAPI produced no video segments", err) {
			s.rejectRungRouteLocked(r.track, routeFor(r.spec.Accel))
		}
		if !ownsDemand {
			// The next media request for this quality can pick the
			// fallback without displacing another rendition.
			return true
		}
		retryErr := s.tryStartRunWithDemandLocked(context.Background(), r.startSeg, r.spec.BigProbe, "video quality recovery")
		if retryErr == nil || errors.Is(retryErr, errStartSuperseded) || errors.Is(retryErr, errStartInterrupted) ||
			errors.Is(retryErr, ErrVAAPIToneCapacity) || errors.Is(retryErr, ErrTooManyTranscodes) ||
			errors.Is(retryErr, core.ErrStreamLimit) || s.closed {
			return true
		}
		s.log.Warn("Could not restart video quality", "err", logredact.SourceError(retryErr), "track", r.track)
		if !s.removeFailedRungLocked(r.track) {
			s.failErr = retryErr
		}
		return true
	}
	return ownsDemand && s.removeFailedRungLocked(r.track)
}

// finish records a run's exit and reacts to failures: a hardware encoder
// that fails is retried at the first unpublished segment, any other
// start failure is retried once with a larger probe, and other mid-stream
// failures are reported to the failure handler.
func (s *Session) finish(r *run) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// watch calls finish only after Done closes, so Err cannot wait here.
	err := redactScopedCommandError(r.proc.Err(), r.spec)
	if err == nil && r.produced == 0 && s.cur == r && s.headerFallbackPending != "" && s.headerFallbackPending == s.input {
		err = errors.New("The encoder exited without writing a video segment.")
	}

	if err != nil {
		s.diagnosticLocked(core.HLSDiagnosticRecord{Resource: "encoder", Error: "encoder exited with an error"})
	}
	r.finished = true
	r.err = err
	r.paused = false
	var argumentError string
	if s.ownedRelay {
		argumentError = s.recordRelayExitLocked(r, err)
	}
	defer s.broadcastLocked()
	// Retirement kills the process through fenceProcess as soon as the
	// encoder is sealed, before advance marks the session closed. That exit
	// is the stop, not a source failure: it must not fail the input or
	// start failover.
	if s.closed || r.stopped || s.encoderRetiringLocked() || s.adjacentWarm != nil && s.adjacentWarm.run == r {
		return
	}
	if err != nil && s.cur == r && s.handoff == nil {
		s.drainFailedInputLocked()
		if drained := s.failedInputDrain; drained != nil {
			// Reopen the scoped input for recovery preflights only after
			// the failed run's reads have actually returned.
			canceled := s.encoder.cancel
			s.mu.Unlock()
			select {
			case <-drained:
			case <-canceled:
				s.mu.Lock()
				return
			}
			s.mu.Lock()
			if s.closed || r.stopped || s.cur != r {
				return
			}
			s.resumeFailedInputLocked(drained)
		}
	}
	if s.adaptiveHLS && !s.isDASH() && !s.liveInput && r.track >= 0 && r.track < len(s.rungs) &&
		r.produced == 0 && s.headerFallbackPending == "" && r.spec.Decision.EncodesVideo(r.spec.Info) {
		if err == nil {
			err = errors.New("The encoder exited without writing a video segment.")
			r.err = err
		}
		if s.recoverRungOpeningLocked(r, err) {
			return
		}
	}
	if s.cur != r {
		return
	}
	stderr := r.stderr.String()
	copyOpeningFailed := err != nil && !s.liveInput && r.produced == 0 && r.spec.Decision.VideoCopy && !r.stalled &&
		!outputStorageFailure(stderr) && (deterministicHeaderFailure(stderr) || invalidMediaOpening(stderr))
	copyMuxFailed := err != nil && !s.liveInput && r.spec.Decision.VideoCopy && !r.stalled && copyMuxInputFailure(stderr)
	if err != nil && !copyOpeningFailed && !copyMuxFailed && outputWriteFailure(stderr) {
		s.failErr = errors.New("The server could not write the stream.")
		s.inputFailed = true
		s.log.Warn("could not write stream output", "err", err, "stderr", tail(r.stderr.String(), 1500))
		return
	}
	if r.spec.RelayCopyStream && r.produced > 0 {
		// Reopening a sequential handoff would replay the same video under
		// later segment numbers. Let the owned relay handle recovery.
		s.endSeg = r.maxDone
		return
	}
	// A timeout can be recorded before the decoder diagnostic arrives.
	// Use the decode fallback selected by the watcher when both are present.
	// Otherwise, retry device failures before counting failures against the release.
	if r.decodeFallback == "" && err != nil && !s.softwareToneMapOnly && (r.hardwareFailure != "" || !r.stalled && r.hardwareInit.failed(stderr)) {
		r.spec.Features.rejectOpenCLIfNoPlatforms(r.stderr.String())
		if s.measuredArchive && r.produced > 0 {
			// A measured archive cannot reopen at a nominal segment boundary.
			s.failErr = fmt.Errorf("%w: %w", errHardwareDevice, err)
			return
		}
		if r.spec.usesHardwarePipeline() {
			if !s.deferVAAPIRungLocked(r, "VAAPI device failed", err) {
				if r.hardwareInit.failed(stderr) {
					s.gpuFailover.rejectFor(s.m, r.spec.Accel, "hardware device failed")
				} else {
					s.gpuFailover.reject(r.spec.Accel, "hardware DASH startup timed out")
				}
				s.gpuFailover.softwareToneOnly = true
			}
		} else {
			s.softwareToneMapOnly = true
			s.forceCPU = true
			s.emitTranscodeFallback(r.spec.Accel.Name, "libx264", "hardware device failed")
		}
		if retryErr := s.startRunForLocked(r.next(), r.spec.BigProbe, "hardware device fallback"); retryErr != nil {
			if errors.Is(retryErr, errCopyRecoveryHardware) {
				s.failCopyRecoveryHardwareLocked(r, err, retryErr)
				return
			}
			s.reportGraphLocked(retryErr)
			if s.m.opts.hardwareOnly && errors.Is(retryErr, errHardwareDevice) {
				s.failErr = retryErr
				s.retireSessionAsync()
			}
		}
		return
	}
	if r.decodeFallback != "" {
		if retryErr := s.retryRunHardwareLocked(r.next(), r.spec.BigProbe, r.decodeFallback); retryErr != nil {
			if errors.Is(retryErr, errCopyRecoveryHardware) {
				s.failCopyRecoveryHardwareLocked(r, err, retryErr)
			} else {
				s.failErr = retryErr
			}
		}
		return
	}
	if err != nil && !r.stalled && r.decodeCorruption != nil && unsupportedHardwareDecode(stderr) {
		s.m.rememberUnsupportedSource(r.spec, r.releaseID)
		if !s.measuredArchive || r.produced == 0 {
			s.softwareDecode = true
			s.releaseContinuationLocked()
			s.emitTranscodeFallback(r.spec.Accel.Name, "software_decode", unsupportedDecodeReason)
			if retryErr := s.retryRunHardwareLocked(r.next(), r.spec.BigProbe, "unsupported hardware decode fallback"); retryErr != nil {
				s.failErr = retryErr
			}
			return
		}
	}
	if err != nil && r.produced == 0 && !s.softwareDecode && r.hardwareInit.vaapiMapFailed(stderr) {
		s.softwareDecode = true
		s.releaseContinuationLocked()
		if retryErr := s.retryRunHardwareLocked(r.startSeg, r.spec.BigProbe, "VAAPI Vulkan frame mapping fallback"); retryErr != nil {
			s.failErr = retryErr
		}
		return
	}
	if s.measuredArchive {
		switch {
		case err == nil && r.produced > 0:
			s.archiveEOF = true
			s.endSeg = r.maxDone
			return
		case err == nil:
			err = errors.New("transcode: archive ended without any video segments")
		case r.produced > 0:
			// Published numbers refer to measured cuts. Reopening at a
			// nominal segment offset could replay or skip those pictures.
			s.failErr = err
			s.notifyInputFailureLocked(r)
			return
		}
	}
	if s.measuredMKV && err == nil && r.produced == 0 {
		err = errors.New("transcode: Matroska copy ended without any video segments")
	}
	var targetErr *liveTargetError
	if errors.As(err, &targetErr) {
		if s.liveRejected == nil {
			s.liveRejected = map[string]bool{}
		}
		s.liveRejected[s.input] = true
		s.failErr = err
		s.endSeg = r.next() - 1
		s.notifyInputFailureLocked(r)
		return // deterministic geometry failure: no hardware or same-source retry
	}
	if s.traceOn() {
		why := "eof"
		if err != nil {
			why = "error"
		}
		s.log.Info("ffmpeg run", "event", "stop", "reason", why, "run", r.seq, "segment", r.startSeg, "maxDone", r.maxDone, "planEnd", r.planEnd, "playhead", s.lastReq, "err", err)
	}
	// Past the end of a shorter replacement there is nothing to read, and a
	// muxer that waits for a first packet (E-AC-3 in fMP4) exits with an error
	// instead of a clean EOF. That is the end of the title, not a fault of the
	// source or the graphics card.
	if err != nil && r.produced == 0 && !r.stalled && s.pastReplacementEndLocked(r.startSeg) {
		s.endSeg = s.replacementEndSegLocked(r.startSeg)
		s.log.Info("ffmpeg finished", "run", r.seq, "lastSegment", s.endSeg, "segment", r.startSeg, "reason", "start is past the end of the replacement source", "err", err)
		return
	}
	// Past an estimated length the source may still go on. Only a run that
	// read no packets counts as an empty one, like a clean exit without output.
	if err != nil && r.produced == 0 && !r.stalled && s.total > 0 && r.startSeg < s.total &&
		s.pastReplacementLengthLocked(r.startSeg) && emptyInputMuxFailure(stderr) && !looksLikeEncoderFailure(stderr, r.spec) {
		s.handleEmptyRestartLocked(r)
		return
	}
	headerRecoveryFailed := s.headerFallbackPending != "" && s.headerFallbackPending == s.input
	if err != nil && !s.liveInput {
		now := time.Now()
		seg := r.next()
		s.lastFailStderr = tail(stderr, 1500)
		s.lastFailureAt = now
		s.totalFailures++
		if s.segFailures == nil {
			s.segFailures = make(map[int]int)
		}
		s.segFailures[seg]++
		if s.clientGoneLocked(now) {
			s.failErr = fmt.Errorf("ffmpeg: %w: %s", err, tail(stderr, 300))
			s.inputFailed = true
			s.sessionExhausted = true
			s.log.Warn("ending transcode session after failure; client gone", "run", r.seq, "segment", seg, "failures", s.totalFailures)
			s.retireSessionAsync()
			return
		}
		if s.skipProbing {
			s.failErr = fmt.Errorf("ffmpeg: %w: %s", err, tail(stderr, 300))
			s.inputFailed = true
			return
		}
	}
	if err != nil && !r.stalled && !s.softwareDecode && (s.liveInput || (s.totalFailures < maxSessionFailures && s.segFailures[r.next()] < maxSegmentFailures)) && decodeInitFailure(r.stderr.String(), r.spec) {
		s.releaseContinuationLocked()
		if s.m.tryAlternateDecode(s.hardware(), &s.gpuFailover, r.spec, s.id) {
			if retryErr := s.startRunForLocked(r.next(), r.spec.BigProbe, "hardware decode fallback"); retryErr != nil {
				s.failErr = retryErr
			}
			return
		}
		s.softwareDecode = true
		if caps := r.spec.Features.decode; caps != nil {
			caps.reject(r.spec.Accel, r.spec.Info.Video())
		}
		// A device that failed to open says nothing about the source.
		if sourceChromaAssumed(r.spec.Accel, r.spec.Info.Video()) && sourceDecodeRefused(r.stderr.String()) {
			s.m.rememberUnsupportedSource(r.spec, r.releaseID)
		}
		s.log.Warn("hardware decode failed; retrying with software decode and hardware encode", "hwaccel", r.spec.Accel.Name)
		s.emitTranscodeFallback(r.spec.Accel.Name, "software_decode", "hardware decode init failed; retrying with software decode")
		if retryErr := s.retryRunHardwareLocked(r.next(), r.spec.BigProbe, "software decode fallback"); retryErr != nil {
			s.failErr = retryErr
		}
		return
	}
	if err != nil && s.cur == r && (s.liveInput || (s.totalFailures < maxSessionFailures && s.segFailures[r.next()] < maxSegmentFailures)) && s.retryQSVLocked(r) {
		return
	}
	log := s.log.With("run", r.seq)
	if s.liveInput && s.cur == r {
		if s.retryNegativeFMP4DecodeTimeLocked(r, err) {
			return
		}
		if err != nil && s.retryMissingLiveAudioLocked(r) {
			return
		}
		if r.spec.RelayCopyChunks && r.produced == 0 {
			// An input the growing MP4 muxer cannot open can still use the
			// ordinary HLS copy path and its completed-cut handoff.
			s.relayCopyChunks = false
			if retryErr := s.startRunForLocked(r.next(), r.spec.BigProbe, "relay copy muxer fallback"); retryErr != nil {
				s.failErr = retryErr
			}
			return
		}
		if err != nil && r.hw && !s.forceCPU && (looksLikeEncoderFailure(r.stderr.String(), r.spec) || r.produced == 0) {
			enc, _ := videoEncoder(r.spec.Decision.VideoCodec, r.spec.Accel, r.spec.Features)
			if looksLikeEncoderFailure(r.stderr.String(), r.spec) {
				s.gpuFailover.rejectEncoderFailure(s.m, r.spec, r.args, r.stderr.String(), "live hardware encoder failed")
			} else {
				s.gpuFailover.reject(r.spec.Accel, "live hardware encoder failed")
			}
			log.Warn("live hardware encoder failed; retrying", "hwaccel", r.spec.Accel.Name, "encoder", enc, "segment", r.next(), "produced", r.produced, "err", err, "stderr", tail(r.stderr.String(), 1500))
		} else if argumentError != "" && r.produced == 0 {
			// Re-plan without a missing filter before giving up on the
			// command. The existing graph fallback keeps the output codec.
			if name := missingFilter(r.stderr.String()); name != "" && s.tryNextGraphLocked(r, name) {
				s.relayArgumentFailure = s.failErr != nil
				return
			}
			s.relayArgumentFailure = true
			s.inputFailed = true
			s.endSeg = r.next() - 1
			s.failErr = fmt.Errorf("ffmpeg arguments rejected: %s", argumentError)
			return
		}
		s.recoverLiveLocked(r, err)
		return
	}
	if err == nil {
		if r.rtx && s.cur == r {
			s.decision.Enhancement.State = "stopped"
			s.decision.Enhancement.Reason = "enhancement run completed"
		}
		// A run bounded by a plan mode boundary that produced up to it
		// has not hit the end of the input: chain the next mode's run
		// when the player is in (or near) this run's range.
		if s.boundaryReadyLocked(r) && r.produced > 0 {
			if s.clientNearLocked(r.planEnd) {
				// Chain even when the player has not fetched this run yet.
				// A governor clamp (or any mode boundary) starts the run
				// ahead of the playhead; declaring EOF there drops the rest
				// of the title.
				log.Debug("ffmpeg finished at plan boundary; chaining", "segment", r.planEnd, "playhead", s.lastReq)
				if err := s.startRunForLocked(r.planEnd, false, "plan boundary exit"); err != nil {
					s.failErr = err
				}
				return
			}
			// The process exited at the cap. This is not the end of the
			// input; resume there once the player arrives.
			s.resumeAt = r.planEnd
			log.Info("transcode run reached its segment cap ahead of the player", "segment", r.planEnd, "playhead", s.lastReq)
			return
		}
		// ffmpeg reached the end of this run's input. That is not the
		// end of the title when the playlist still lists later
		// segments: a remux of a cached debrid source often EOFs after
		// one buffered window (lab: 620–692 of 730). Declaring endSeg
		// there 404s the next sequential fetch and the player sits on
		// "seeking". Hold a resume, or chain if the playhead is already
		// there. A run that produced nothing at n is a GOP-boundary
		// hole or a real short file: alias n and advance once, then
		// cap (lab: 143 empty restarts at 695 → 502).
		if r.produced > 0 {
			s.emptyRuns = 0
			s.emptyAt = -1
			s.lastReal = r.maxDone
			if s.total > 0 && r.maxDone < s.total-1 && !s.pastReplacementEndLocked(r.maxDone+1) {
				next := r.maxDone + 1
				if s.clientNearLocked(next) {
					log.Info("transcode run ended before the title; continuing", "segment", next, "playhead", s.lastReq, "total", s.total)
					if err := s.startRunForLocked(next, false, "title continues"); err != nil {
						s.failErr = err
					}
					return
				}
				s.resumeAt = next
				log.Info("transcode run ended before the title", "lastSegment", r.maxDone, "resumeAt", next, "playhead", s.lastReq, "total", s.total)
				return
			}
			if s.measuredMKV {
				s.measuredMKVEOF = true
				s.endSeg = len(s.measuredMKVCuts) - 1
			} else {
				s.endSeg = r.maxDone
			}
		} else if s.total > 0 && r.startSeg > 0 && r.startSeg < s.total {
			s.handleEmptyRestartLocked(r)
			return
		} else {
			s.endSeg = r.startSeg - 1
		}
		log.Info("ffmpeg finished", "lastSegment", s.endSeg)
		return
	}
	log.Warn("ffmpeg failed", "err", err, "segments", r.produced, "stderr", tail(stderr, 1500))
	if s.cur != r {
		return
	}
	// The in-band parameter set filter parses the source record before the
	// header. A record it cannot read stops the run at start; copy that
	// session without the rebuild, as before #783, instead of failing it.
	if r.produced == 0 && !s.keepSourceRecord && parameterSetFilterFailed(stderr, r.spec.rebuildParameterSets()) {
		s.keepSourceRecord = true
		log.Warn("in-band parameter set filter failed to start; copying the source record", "filter", r.spec.rebuildParameterSets())
		if retryErr := s.startRunForLocked(r.startSeg, r.spec.BigProbe, "parameter set filter fallback"); retryErr != nil {
			s.failErr = retryErr
		}
		return
	}
	// A larger probe can help when input analysis did not find the moov or
	// codec parameters. A DV8 mux error alone supplies no such evidence.
	inputDiagnostics := strings.ToLower(stderr)
	needsMP4Probe := strings.Contains(inputDiagnostics, "moov atom not found") ||
		strings.Contains(inputDiagnostics, "could not find codec parameters") ||
		(!r.spec.copiesMP4DV8ToHLS() && deterministicHeaderFailure(stderr))
	if !s.liveInput && r.produced == 0 && !r.spec.BigProbe && r.spec.Decision.VideoCopy &&
		isMP4Container(r.spec.Info.Container) && needsMP4Probe {
		if retryErr := s.startRunForLocked(r.startSeg, true, "MP4 copy header probe"); retryErr == nil {
			return
		}
	}
	if !s.liveInput && r.produced == 0 && (copyOpeningFailed || deterministicHeaderFailure(stderr) || headerRecoveryFailed) {
		s.failErr = fmt.Errorf("ffmpeg header failed: %w: %s", err, tail(stderr, 500))
		if copyOpeningFailed {
			s.copyHeaderRecovery = true
			s.headerCopyFailure = &core.PlaybackFileError{Cause: s.failErr}
		}
		if s.recoverHeaderLocked(r) {
			return
		}
		if s.headerRejected == nil {
			s.headerRejected = make(map[string]bool)
		}
		s.headerRejected[s.input] = true
		if s.headerCopyFailure != nil {
			if copyOpeningFailed {
				s.failErr = s.headerCopyFailure
			} else {
				s.failErr = errors.Join(s.headerCopyFailure, s.failErr)
			}
		}
		s.restoreHeaderCopyDecisionLocked()
		s.notifyInputFailureLocked(r)
		return
	}

	seg := r.next()
	if s.totalFailures >= maxSessionFailures || s.segFailures[seg] >= maxSegmentFailures {
		s.failErr = fmt.Errorf("ffmpeg: %w: %s", err, tail(stderr, 300))
		if copyMuxFailed {
			s.failErr = &core.PlaybackFileError{Cause: s.failErr}
		}
		if s.totalFailures >= maxSessionFailures {
			s.sessionExhausted = true
		}
		log.Warn("transcode failure limit reached; stopping retries", "segment", seg, "segFailures", s.segFailures[seg], "totalFailures", s.totalFailures)
		s.notifyInputFailureLocked(r)
		return
	}
	if s.retryNegativeFMP4DecodeTimeLocked(r, err) {
		return
	}
	if r.stalled && !s.inputFailed && s.takeStallRetry(time.Now()) {
		if startErr := s.startRunForLocked(r.next(), false, "stalled encoder recovery"); startErr == nil {
			return
		} else {
			err = startErr
		}
	}
	if r.rtx && r.produced == 0 && !s.inputFailed {
		s.fallbackRTXLocked("native VSR run failed before producing segments", r.startSeg)
		if err := s.startRunForLocked(r.startSeg, r.spec.BigProbe, "rtx fallback"); err != nil {
			s.failErr = err
		}
		return
	}
	if r.rtx {
		s.decision.Enhancement.State = "fallback"
		s.decision.Enhancement.Reason = "native VSR input/process failed"
	}
	// A DASH hardware graph can fail before writing its first fragment with
	// driver-specific text or a missing hardware filter. Retry the same
	// segment with another device before classifying it as a graph error.
	if s.isDASH() && r.hw && r.produced == 0 && !s.forceCPU && !r.stalled && !s.inputFailed {
		if !s.deferVAAPIRungLocked(r, "VAAPI DASH startup failed", err) {
			if looksLikeEncoderFailure(stderr, r.spec) {
				s.gpuFailover.rejectEncoderFailure(s.m, r.spec, r.args, stderr, "hardware DASH startup failed")
			} else {
				s.gpuFailover.reject(r.spec.Accel, "hardware DASH startup failed")
			}
			log.Warn("hardware encoder failed; retrying", "hwaccel", r.spec.Accel.Name, "segment", r.startSeg)
		}
		if retryErr := s.startRunForLocked(r.startSeg, r.spec.BigProbe, "hardware startup fallback"); retryErr != nil {
			s.failErr = retryErr
			if s.m.opts.hardwareOnly && errors.Is(retryErr, errHardwareDevice) {
				s.retireSessionAsync()
			}
		}
		return
	}
	if r.produced == 0 {
		if name := missingFilter(stderr); name != "" {
			if s.tryNextGraphLocked(r, name) {
				return
			}
			_ = s.reportGraphLocked(&GraphError{Message: filterUnavailableMessage(name)})
			return
		}
		if namelessFilterMiss(stderr) {
			_ = s.reportGraphLocked(&GraphError{Message: "FFmpeg rejected a filter in this graph. The same graph will not be retried."})
			return
		}
	}
	if !r.stalled && r.hw && !s.forceCPU && looksLikeEncoderFailure(stderr, r.spec) {
		next := r.next()
		if !s.deferVAAPIRungLocked(r, "VAAPI encoder failed", err) {
			s.gpuFailover.rejectEncoderFailure(s.m, r.spec, r.args, stderr, "hardware encoder failed")
			log.Warn("hardware encoder failed; retrying", "hwaccel", r.spec.Accel.Name, "segment", next, "rateControl", rateControlFailure(r.spec, stderr))
		}
		if retryErr := s.startRunForLocked(next, r.spec.BigProbe, "hardware fallback"); retryErr != nil {
			if errors.Is(retryErr, errCopyRecoveryHardware) {
				s.failCopyRecoveryHardwareLocked(r, err, retryErr)
			} else {
				s.failErr = retryErr
				if s.m.opts.hardwareOnly && errors.Is(retryErr, errHardwareDevice) {
					s.retireSessionAsync()
				}
			}
		}
		return
	}
	if s.recoverCopyLocked(r, stderr) {
		return
	}
	if copyMuxFailed {
		s.copyHeaderRecovery = true
		s.failErr = &core.PlaybackFileError{Cause: fmt.Errorf("ffmpeg: %w: %s", err, tail(stderr, 500))}
		s.notifyInputFailureLocked(r)
		return
	}

	if r.produced == 0 && !r.stalled {
		s.failures++
		s.failErr = fmt.Errorf("ffmpeg: %w: %s", err, tail(stderr, 300))
		if s.failures == 1 {
			if s.retryWithBackoffLocked(r, r.startSeg, true, "start retry") {
				return
			}
			if s.closed || s.sessionExhausted {
				return
			}
		}
	} else {
		s.failErr = fmt.Errorf("ffmpeg: %w: %s", err, tail(stderr, 300))
	}
	// Standalone HLS sessions (no playback failover callback) can skip past a
	// localized corrupt mid-stream segment range with exponential backoff and
	// a hard cap. When playback failover is wired, failover runs first so an
	// alternate release recovers the segment without skipping media.
	if s.canSkipStandaloneCorruptLocked(seg, stderr, err) {
		if s.publishBoundaryAliasLocked(seg) {
			if s.skippedSegs == nil {
				s.skippedSegs = make(map[int]bool)
			}
			s.skippedSegs[seg] = true
			s.damagedSkips++
			s.damagedStreak++
			s.failures = 0
			s.broadcastLocked()
			log.Warn("skipping damaged segment", "segment", seg, "next", seg+1, "damagedSkips", s.damagedSkips)
			if s.retryWithBackoffLocked(r, seg+1, true, "damaged segment skip") {
				return
			}
			if s.closed || s.sessionExhausted {
				return
			}
		}
	}
	s.notifyInputFailureLocked(r)
}

func (s *Session) canSkipStandaloneCorruptLocked(seg int, stderr string, err error) bool {
	if s.m != nil && (s.m.opts.onInputFailure != nil || s.m.opts.onFailure != nil) {
		return false
	}
	if s.liveInput || s.isDASH() || seg <= 0 || (s.total > 0 && seg+1 >= s.total) {
		return false
	}
	if len(s.done) == 0 || !s.done[0][seg-1] {
		return false
	}
	if s.damagedSkips >= maxDamagedSkipsSession || s.damagedStreak >= maxDamagedSkipsIncident {
		return false
	}
	if s.totalFailures >= maxSessionFailures || s.segFailures[seg+1] >= maxSegmentFailures {
		return false
	}
	return looksLikeCorruptInput(stderr, err)
}

// retryWithBackoffLocked waits out an exponential backoff (releasing s.mu so
// Close/SwapInput are never blocked), re-verifies that the session and client
// are still alive, and starts the retry run.
func (s *Session) retryWithBackoffLocked(r *run, seg int, bigProbe bool, reason string) bool {
	delay := s.retryBackoffLocked(s.totalFailures)
	s.retryGen++
	gen := s.retryGen
	s.retryRecovering = true
	var cancel <-chan struct{}
	if s.encoder != nil {
		cancel = s.encoder.cancel
	}
	s.mu.Unlock()
	canceled := false
	if delay > 0 {
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-cancel:
			canceled = true
		}
		timer.Stop()
	}
	s.mu.Lock()
	if s.retryGen == gen {
		s.retryRecovering = false
	}
	if canceled || s.closed || s.cur != r {
		return true
	}
	if s.clientGoneLocked(time.Now()) {
		s.inputFailed = true
		s.sessionExhausted = true
		s.log.Warn("ending transcode session during retry backoff; client gone", "segment", seg, "failures", s.totalFailures)
		s.retireSessionAsync()
		return true
	}
	if s.sessionExhausted || s.inputFailed {
		return false
	}
	if err := s.startRunForLocked(seg, bigProbe, reason); err != nil {
		s.failErr = err
		return false
	}
	return true
}

func (s *Session) notifyInputFailureLocked(r *run) {
	if s.inputFailed {
		return
	}
	s.inputFailed = true
	var fileFailure *core.PlaybackFileError
	if r.produced == 0 && !r.stalled && !errors.As(s.failErr, &fileFailure) && encoderStartupOutputError(r.stderr.String()) {
		s.failErr = fmt.Errorf("%w: %w", ErrStartupOutput, s.failErr)
	} else if s.input != "" {
		if s.failedInputs == nil {
			s.failedInputs = make(map[string]bool)
		}
		s.failedInputs[s.input] = true
	}
	if h := s.m.opts.onInputFailure; h != nil {
		at, input, ferr := s.segStart(r.next()), s.input, s.failErr
		s.runInputFailureHandlerLocked(func() { h(s.id, input, at, ferr) })
	} else if h := s.m.opts.onFailure; h != nil {
		at := s.segStart(r.next())
		ferr := s.failErr
		s.runInputFailureHandlerLocked(func() { h(s.id, at, ferr) })
	}
}

func (s *Session) runInputFailureHandlerLocked(handle func()) {
	if s.liveInput || s.isDASH() {
		go handle()
		return
	}
	s.inputRecoveryHandlers++
	s.inputRecoveryPending = true
	s.broadcastLocked()
	go func() {
		handle()
		s.mu.Lock()
		defer s.mu.Unlock()
		s.inputRecoveryHandlers--
		// A replacement can fail while the original handler is still
		// walking candidates. Keep waiting until that recovery also ends.
		if s.inputRecoveryHandlers == 0 && s.inputRecoveryPending {
			s.inputRecoveryPending = false
			s.broadcastLocked()
		}
	}()
}

// recoverCopyLocked handles a fatal packet conversion in the MP4-to-Annex-B
// copy path. A decoder can conceal a damaged NAL that the copy bitstream
// filter rejects. TS carries replacement parameter sets in-band; static
// headers and HDR/DV contracts cannot safely make this transition here.
func (s *Session) recoverCopyLocked(r *run, stderr string) bool {
	v := s.info.Video()
	if s.copyFallback || s.inputFailed || s.liveInput || s.isDASH() ||
		s.videoTranscodingOff() ||
		s.container != ContainerMPEGTS || !r.spec.Decision.VideoCopy ||
		v == nil || v.Codec != "h264" || encodedRange(v) != rangeSDR ||
		!strings.Contains(strings.ToLower(stderr), "error applying bitstream filters") {
		return false
	}
	next := r.next()
	s.copyFallback = true
	d := s.decision
	d.Kind, d.VideoCopy, d.VideoCodec = core.DecisionTranscode, false, "h264"
	if d.BitrateKbps <= 0 {
		d.BitrateKbps = s.info.BitrateKbps
	}
	d.Reason += "; copied video packet conversion failed; encoding video"
	s.decision = d
	if len(s.rungs) > 0 {
		s.rungs[0].decision = d
	}
	s.copyDiscontinuities = map[int]bool{next: true}
	s.playlist = nil
	s.log.Warn("copy packet conversion failed; encoding video", "segment", next)
	if err := s.startRunForLocked(next, r.spec.BigProbe, "copy packet recovery"); err != nil {
		s.failErr = err
	}
	return true
}

// restartBudget bounds attempts in a sliding window even if every attempt
// produces some output. It can also be used for other encoder continuations.
type restartBudget []time.Time

func (b *restartBudget) take(now time.Time, limit int, window time.Duration) bool {
	kept := (*b)[:0]
	for _, at := range *b {
		if now.Sub(at) < window {
			kept = append(kept, at)
		}
	}
	*b = kept
	if len(kept) >= limit {
		return false
	}
	*b = append(kept, now)
	return true
}

// continueAfterExitLocked resumes at the first segment the run did not
// publish. Callers own the timeline and decide whether a discontinuity is
// required before invoking this shared encoder transition.
func (s *Session) continueAfterExitLocked(r *run, reason string) error {
	return s.startRunForLocked(r.next(), false, reason)
}

// Normalization changes the output clock. Retry once before publishing the
// init for this scope so an established player clock stays fixed.
func (s *Session) retryNegativeFMP4DecodeTimeLocked(r *run, err error) bool {
	if !errors.Is(err, errNegativeFMP4DecodeTime) || r.produced != 0 || r.spec.NormalizeNegativeDTS {
		return false
	}
	if _, retained := s.clockLocked(r.startSeg, runTrack(s, r)); retained != nil {
		return false
	}
	s.normalizeNegativeDTS = true
	if retryErr := s.startRunForLocked(r.startSeg, r.spec.BigProbe, "negative fMP4 decode time"); retryErr != nil {
		s.failErr = fmt.Errorf("retry after %w: %w", err, retryErr)
	}
	return true
}

// recoverLiveLocked reconnects an active live HLS session at the next
// unpublished segment. Delivered media replenishes the consecutive-failure
// allowance; a separate sliding ceiling still bounds rapid reconnects.
func (s *Session) recoverLiveLocked(r *run, err error) {
	next := r.next()
	if err == nil && r.produced > 0 && s.liveEndOnEOF {
		s.endSeg = next - 1
		return
	}
	now := time.Now()
	reason := "EOF"
	if err != nil {
		reason = "encoder exit: " + err.Error()
	}
	stderr := strings.ToLower(r.stderr.String())
	if strings.Contains(stderr, "corrupt") || strings.Contains(stderr, "pes packet size mismatch") {
		reason += " (corrupt input observed)"
	}
	stopped := s.stoppedAt.Load() != 0
	idle := stopped || (s.m.opts.idleTimeout > 0 && now.Sub(s.LastAccess()) >= s.m.opts.idleTimeout)
	var delay time.Duration
	var allowed bool
	if err == nil && r.produced > 0 && !idle {
		// A live output whose caller leaves recovery to this session can
		// reconnect immediately after a clean exit that produced media.
		allowed = s.liveRestarts.take(now, 28, 30*time.Second)
	} else {
		delay, allowed = s.liveRecoveryDelay(now, r)
	}
	if idle || !allowed {
		endReason := "restart limit reached"
		if stopped {
			endReason = "client stopped"
		} else if idle {
			endReason = "session idle"
		}
		s.endSeg = next - 1
		s.inputFailed = true
		s.failErr = fmt.Errorf("live source ended: %s: %s", endReason, reason)
		s.log.Warn("live encoder recovery ended", "reason", endReason, "exit", reason, "restarts", len(s.liveRestarts), "lastSegment", s.endSeg)
		if stopped {
			s.retireSessionAsync()
		}
		return
	}
	s.liveRecovering = true
	timer := time.NewTimer(delay)
	cancel := s.encoder.cancel
	s.mu.Unlock()
	select {
	case <-timer.C:
	case <-cancel:
	}
	timer.Stop()
	s.mu.Lock()
	if s.cur != r {
		return
	}
	s.liveRecovering = false
	if s.closed {
		return
	}
	if next > 0 {
		if s.liveDiscontinuities == nil {
			s.liveDiscontinuities = make(map[int]bool)
		}
		s.liveDiscontinuities[next] = true
	}
	s.log.Warn("restarting live encoder", "reason", reason, "segment", next, "restart", len(s.liveRestarts))
	if startErr := s.continueAfterExitLocked(r, "live input recovery"); startErr != nil {
		s.endSeg = next - 1
		s.inputFailed = true
		s.failErr = startErr
		s.log.Warn("live encoder recovery failed", "err", startErr)
	}
}

func outputStorageFailure(stderr string) bool {
	text := strings.ToLower(stderr)
	for _, reason := range []string{"no space left on device", "disk quota exceeded", "read-only file system", "file too large"} {
		if strings.Contains(text, reason) {
			return true
		}
	}
	return false
}

// A packet that the muxer rejects is a file failure only when FFmpeg also
// identifies malformed input. Generic output write errors can belong to disk.
func copyMuxInputFailure(stderr string) bool {
	text := strings.ToLower(stderr)
	return !outputStorageFailure(text) &&
		(strings.Contains(text, "error muxing a packet") || strings.Contains(text, "av_interleaved_write_frame")) &&
		(looksLikeCorruptInput(text, nil) || strings.Contains(text, "error applying bitstream filters"))
}

// Match definitive output failures, since generic trailer and mux errors
// can also be secondary to an encoder failing to produce any packets.
func outputWriteFailure(stderr string) bool {
	if outputStorageFailure(stderr) {
		return true
	}
	l := strings.ToLower(stderr)
	for _, line := range strings.Split(l, "\n") {
		if strings.Contains(line, "av_interleaved_write_frame") || strings.Contains(line, "error muxing a packet") ||
			strings.Contains(line, "error writing output") || strings.Contains(line, "failed to open segment") {
			return true
		}
	}
	return false
}

func encoderStartupOutputError(stderr string) bool {
	if outputWriteFailure(stderr) {
		return false
	}
	text := strings.ToLower(stderr)
	for _, marker := range []string{
		"error while opening encoder", "error opening encoder", "could not open encoder",
		"error initializing output stream", "error submitting a frame to the encoder",
		"error encoding a frame", "could not write header",
	} {
		if strings.Contains(text, marker) {
			return true
		}
	}
	return false
}

// looksLikeEncoderFailure tells a hardware encoder/filter failure apart
// from an input failure, so only the former switches the session to CPU.
const noFilteredFrames = "no filtered frames for output stream"

// emptyInputMuxFailure reports the fMP4 muxer's error for a run whose input
// had no packets: it cannot describe E-AC-3 or AC-3 without a first one.
func emptyInputMuxFailure(stderr string) bool {
	l := strings.ToLower(stderr)
	return strings.Contains(l, noFilteredFrames) &&
		strings.Contains(l, "cannot write moov atom before")
}

func looksLikeEncoderFailure(stderr string, spec runSpec) bool {
	if outputWriteFailure(stderr) {
		return false
	}
	if strings.TrimSpace(stderr) == "" || (spec.Accel.Name == AccelVAAPI && vaapiVulkanDeviceLost(stderr)) {
		return true
	}
	// An input without packets says "No filtered frames"; that is not a filter
	// or hardware failure. Any other line still counts.
	l := strings.ReplaceAll(strings.ToLower(stderr), noFilteredFrames, "")
	enc, _ := videoEncoder(spec.Decision.VideoCodec, spec.Accel, spec.Features)
	for _, k := range []string{strings.ToLower(enc), "encoder", "hwaccel", "hwupload", "hw_frames", "hardware",
		"device", "vaapi", "cuda", "nvenc", "qsv", "videotoolbox", "amf", "d3d11", "dxva2", "scale_vt", "tonemap_vaapi", "tonemap_d3d11", "impossible to convert",
		"function not implemented", "filter", "pixel format"} {
		if k != "" && strings.Contains(l, k) {
			return true
		}
	}
	return false
}

func missingFilter(stderr string) string {
	m := missingFilterRE.FindStringSubmatch(stderr)
	if len(m) == 0 {
		return ""
	}
	if m[1] != "" {
		return m[1]
	}
	if len(m) > 2 {
		return m[2]
	}
	return ""
}

func namelessFilterMiss(stderr string) bool {
	l := strings.ToLower(stderr)
	return strings.Contains(l, "filter not found") || strings.Contains(l, "no such filter")
}

// tryNextGraphLocked drops a filter ffmpeg says is missing and starts the
// next graph when that graph is different. It reports a terminal graph
// error itself when nothing else can play the video.
func (s *Session) tryNextGraphLocked(r *run, name string) bool {
	if s.deniedFilters == nil {
		s.deniedFilters = map[string]bool{}
	}
	if s.deniedFilters[name] || s.filterFallbacks >= 4 {
		return false
	}
	s.deniedFilters[name] = true
	s.filterFallbacks++
	next := r.spec
	next.Features = s.featuresLocked()
	if err := graphFailure(next); err != nil {
		_ = s.reportGraphLocked(err)
		return true
	}
	if filterGraph(buildArgs(next)) == filterGraph(buildArgs(r.spec)) {
		return false
	}
	s.log.Warn("ffmpeg filter missing; trying the next graph", "filter", name, "run", r.seq)
	if err := s.startRunForLocked(r.startSeg, false, "filter fallback"); err != nil {
		s.failErr = err
	}
	return true
}

func (s *Session) reportGraphLocked(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, errNoContinuation) {
		s.failErr = err
		return err
	}
	if s.softwareToneMapOnly || errors.Is(err, errHardwareDevice) {
		if !errors.Is(err, errHardwareDevice) {
			err = fmt.Errorf("%w: %w", errHardwareDevice, err)
		}
		s.failErr = err
		return err
	}
	s.failErr = err
	s.inputFailed = true
	s.failures = 2
	if s.m != nil {
		s.m.noteGraphError(err)
	}
	if s.graphReported || s.closed {
		return err
	}
	s.graphReported = true
	if s.log != nil {
		s.log.Warn("transcode graph rejected", "err", err)
	}
	if s.m == nil {
		return err
	}
	at := s.segStart(0)
	if s.cur != nil {
		at = s.segStart(s.cur.next())
	}
	id, input, ferr := s.id, s.input, err
	if h := s.m.opts.onInputFailure; h != nil {
		go h(id, input, at, ferr)
		return err
	}
	if h := s.m.opts.onFailure; h != nil {
		go h(id, at, ferr)
	}
	return err
}

// Two delivered segments covering at least four seconds are useful playback,
// rather than an HTTP 200 or a few corrupt packets. Keep the burst ceiling
// independent of this replenishment so progress cannot create a retry storm.
func (s *Session) liveRecoveryDelay(now time.Time, r *run) (time.Duration, bool) {
	healthy := r.produced >= 2 && s.deliveredSeg >= r.startSeg+1 && s.deliveredCount >= 2 && time.Duration(s.deliveredCount)*s.segDur >= 4*time.Second && now.Sub(r.started) >= 2*time.Second
	if healthy {
		s.liveFailures = 0
	}
	if s.liveFailures >= 7 || !s.liveRestarts.take(now, 28, 30*time.Second) {
		return 0, false
	}
	s.liveFailures++
	return 250 * time.Millisecond << min(s.liveFailures-1, 4), true
}

// Deterministic initialization failures cannot be repaired by probing the same
// bytes again. Keep this classification narrow: transport outages still use
// the normal recovery path.
// parameterSetFilterFailed reports a run whose in-band parameter set filter
// (filter, "" when the run had none) did not initialize.
func parameterSetFilterFailed(stderr, filter string) bool {
	return filter != "" && strings.Contains(strings.ToLower(stderr), "error initializing bitstream filter: "+filter)
}

func deterministicHeaderFailure(stderr string) bool {
	l := strings.ToLower(stderr)
	return strings.Contains(l, "no parameter sets in the extradata") ||
		strings.Contains(l, "could not write header") || strings.Contains(l, "error initializing output stream")
}

func invalidMediaOpening(diagnostic string) bool {
	text := strings.ToLower(diagnostic)
	for _, transport := range []string{"http error", "server returned", "connection reset", "connection refused", "timed out", "input/output error"} {
		if strings.Contains(text, transport) {
			return false
		}
	}
	return strings.Contains(text, "moov atom not found") ||
		strings.Contains(text, "invalid data found when processing input") ||
		strings.Contains(text, "ebml header parsing failed")
}

// recoverHeaderLocked permits one copy-to-encode attempt per input and at
// most eight failing header attempts per minute across all input swaps.
func (s *Session) recoverHeaderLocked(r *run) bool {
	if s.videoTranscodingOff() {
		return false
	}
	if !r.spec.Decision.VideoCopy {
		return false
	}
	v := s.info.Video()
	if v == nil || (v.Codec != "hevc" && v.Codec != "h264") {
		return false
	}
	// A published Dolby Vision track cannot turn into a base-layer encode.
	// Fail over instead of silently changing the client's retained format.
	if s.contract != nil && (s.contract.dv || s.contract.rng == rangeDV) {
		return false
	}
	if encodedRange(v) == rangeDV {
		return false
	}
	if s.headerInputs == nil {
		s.headerInputs = make(map[string]int)
	}
	now := time.Now()
	if s.headerInputs[s.input] > 0 || !s.headerRestarts.take(now, 8, time.Minute) {
		return false
	}
	s.headerInputs[s.input]++
	s.headerLastFailure = now
	d := s.decision
	d.Kind, d.VideoCopy, d.VideoCodec = core.DecisionTranscode, false, v.Codec
	d.StripDolbyVision, d.ConvertDolbyVision = false, false
	if d.BitrateKbps <= 0 {
		d.BitrateKbps = bitrateCeiling(v.Height, v.Codec)
	}
	d.Reason += "; video copy header failed; encoding video"
	copyDecision := s.decision
	s.headerCopyDecision = &copyDecision
	s.decision = d
	if len(s.rungs) > 0 {
		s.rungs[0].decision = d
	}
	s.playlist = nil
	s.log.Warn("copy header failed; trying video encode once", "run", r.seq)
	// Prevent requests from racing the delayed fallback and starting copies.
	s.headerRecovering = true
	s.headerFallbackPending = s.input
	s.copyHeaderRecovery = true
	headerErr := s.failErr
	if s.headerCopyFailure != nil {
		headerErr = s.headerCopyFailure
	}
	timer := time.NewTimer(s.headerRecoveryDelayLocked())
	cancel := s.encoder.cancel
	s.mu.Unlock()
	select {
	case <-timer.C:
	case <-cancel:
	}
	timer.Stop()
	s.mu.Lock()
	if s.closed || s.cur != r {
		return true
	}
	s.headerRecovering = false
	if err := s.startRunForLocked(r.startSeg, true, "copy header fallback"); err != nil {
		if s.headerRejected == nil {
			s.headerRejected = make(map[string]bool)
		}
		s.headerRejected[s.input] = true
		s.restoreHeaderCopyDecisionLocked()
		s.failErr = errors.Join(headerErr, err)
		s.notifyInputFailureLocked(r)
	}
	return true
}

func (s *Session) failCopyRecoveryHardwareLocked(r *run, runErr, retryErr error) {
	s.failErr = errors.Join(s.headerCopyFailure, fmt.Errorf("ffmpeg: %w: %s", runErr, tail(r.stderr.String(), 300)), retryErr)
	s.restoreHeaderCopyDecisionLocked()
	s.notifyInputFailureLocked(r)
}

// A failed encode has published no media. Route the next release using the
// copy decision that the client accepted before this temporary encode.
func (s *Session) restoreHeaderCopyDecisionLocked() {
	s.headerCopyFailure = nil
	s.headerFallbackPending = ""
	if s.headerCopyDecision != nil {
		s.decision = *s.headerCopyDecision
		if len(s.rungs) > 0 {
			s.rungs[0].decision = s.decision
		}
		s.headerCopyDecision = nil
		s.playlist = nil
	}
}

// headerRecoveryBase is the production headerRecoveryDelayLocked unit.
const headerRecoveryBase = 500 * time.Millisecond

func (s *Session) headerRecoveryDelayLocked() time.Duration {
	base := headerRecoveryBase
	if s.m != nil && s.m.opts.headerRecoveryBase > 0 {
		base = s.m.opts.headerRecoveryBase
	}
	return base * time.Duration(1<<min(max(0, len(s.headerRestarts)-1), 3))
}
