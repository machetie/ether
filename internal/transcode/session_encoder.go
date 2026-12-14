package transcode

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
)

const (
	// defaultDASHBacklogPauseBytes pauses a DASH encoder once uncollected
	// chunks in run-N/ reach this size, even if published segments lag.
	defaultDASHBacklogPauseBytes int64 = 256 << 20
	// defaultDASHBacklogStopBytes stops a DASH encoder whose uncollected
	// chunk backlog grows past the pause threshold (e.g. pause unsupported
	// or a pause signal that did not hold).
	defaultDASHBacklogStopBytes int64 = 512 << 20
)

func (s *Session) dashBacklogLimits() (pauseBytes, stopBytes int64) {
	pauseBytes, stopBytes = defaultDASHBacklogPauseBytes, defaultDASHBacklogStopBytes
	if s.m != nil {
		if s.m.opts.dashBacklogPause > 0 {
			pauseBytes = s.m.opts.dashBacklogPause
		}
		if s.m.opts.dashBacklogStop > 0 {
			stopBytes = s.m.opts.dashBacklogStop
		}
	}
	if stopBytes < pauseBytes {
		stopBytes = pauseBytes
	}
	return pauseBytes, stopBytes
}

func (s *Session) progressSegLocked(r *run) (int, bool) {
	if r == nil || s.segDur <= 0 || s.measuredMKV {
		return 0, false
	}
	r.progressMu.Lock()
	out := r.progress.OutTime
	relative := r.outTimeRelative
	r.progressMu.Unlock()
	if out <= 0 {
		return 0, false
	}
	mediaTime := out
	if relative || (!r.spec.titleClock() && r.spec.Start > 0 && out < r.spec.Start) {
		mediaTime = r.spec.Start + out
	}
	var seg int
	if s.plan != nil {
		seg = s.plan.IndexAt(mediaTime - s.base)
	} else {
		seg = int((mediaTime - s.base) / s.segDur)
	}
	if seg < r.startSeg {
		return 0, false
	}
	if s.total > 0 && seg >= s.total {
		seg = s.total - 1
	}
	return seg, true
}

// encoderSegLocked reports the furthest segment the encoder has produced,
// combining published output, the leading DASH track, uncollected chunks on
// disk, and ffmpeg's reported out_time.
func (s *Session) encoderSegLocked(r *run) (int, bool) {
	if r == nil {
		return 0, false
	}
	seg, ok := 0, false
	add := func(n int) {
		if !ok || n > seg {
			seg, ok = n, true
		}
	}
	if r.produced > 0 {
		add(r.maxDone)
	}
	if r.hasLead {
		add(r.leadDone)
	}
	if r.hasDashDiskSeg {
		add(r.dashDiskSeg)
	}
	if pSeg, pok := s.progressSegLocked(r); pok {
		add(pSeg)
	}
	return seg, ok
}

// throttleLocked keeps ffmpeg from running far ahead of the player, so a
// remux does not pull a whole title from Usenet up front: it suspends
// ffmpeg and resumes it as the player catches up. Where processes cannot be
// suspended (Windows) it stops ffmpeg instead and restarts it at the next
// missing segment in time.
func (s *Session) throttleLocked() {
	if s.archiveInput || s.measuredMatroskaAwaitOpeningLocked() || (s.m.opts.maxAhead <= 0 && !s.speculative) || s.info.Duration <= 0 {
		return
	}
	limit := s.aheadLimit()
	r := s.cur
	if r == nil || r.finished {
		// A text subtitle request waiting past the window stretches it: a
		// native HLS player buffers subtitles ahead of video and stalls
		// playback when a subtitle fragment fails (subtitleDemandLocked).
		want := s.subtitleDemandLocked(s.wantTrack)
		if s.resumeAt >= 0 && s.endSeg < 0 && (s.resumeAt-s.lastReq <= limit/2 || want >= s.resumeAt) && !s.closed {
			at := s.resumeAt
			s.log.Debug("throttle: restarting ffmpeg", "segment", at)
			if err := s.startRunForLocked(at, false, "throttle resume"); err != nil {
				s.log.Warn("throttle: restart failed", "err", err)
			}
		}
		return
	}
	encoderSeg, hasEncoderSeg := s.encoderSegLocked(r)
	ahead := 0
	if hasEncoderSeg {
		ahead = encoderSeg - s.lastReq
	}
	backlogPause, backlogStop := s.dashBacklogLimits()
	backlogOver := r.dashBacklogBytes >= backlogPause
	backlogHard := r.dashBacklogBytes >= backlogStop
	starved := r.hasMinDrained && r.minDrainedSeg < s.lastReq
	// The subtitle demand only stretches the lead window: the chunk backlog
	// limits still pause and stop the run as before.
	want := s.subtitleDemandLocked(r.track)
	subtitlePending := want > r.maxDone

	// SIGSTOP on the ffmpeg pid does not always stop a VideoToolbox encode.
	// One extra segment can land after the signal; a run that keeps
	// producing (segments or uncollected chunk backlog) has to be stopped or
	// it reaches the eviction window or fills disk.
	if r.paused {
		pausedCeiling := r.pausedDone
		if r.hasPausedLead && r.pausedLead > pausedCeiling {
			pausedCeiling = r.pausedLead
		}
		if (hasEncoderSeg && encoderSeg > pausedCeiling+2) ||
			(backlogHard && r.dashBacklogBytes > r.pausedBacklogBytes) {
			s.stopForLeadLocked(r, ahead)
			return
		}
	}
	switch {
	case !r.paused && (((ahead > limit && !subtitlePending) || backlogOver) && (!starved || backlogHard)):
		if !s.noPause {
			err := r.proc.Pause()
			if err == nil {
				r.paused = true
				r.pausedDone = r.maxDone
				if hasEncoderSeg {
					r.pausedLead = encoderSeg
					r.hasPausedLead = true
				}
				r.pausedBacklogBytes = r.dashBacklogBytes
				s.log.Debug("throttle: paused ffmpeg", "ahead", ahead, "playhead", s.lastReq, "backlogBytes", r.dashBacklogBytes)
				return
			}
			if !errors.Is(err, ErrPauseUnsupported) {
				return
			}
			s.noPause = true
		}
		if r.produced > 0 && r.maxDone-s.lastReq > limit {
			resume := r.maxDone + 1
			s.stopRunForLocked("pause unsupported")
			s.resumeAt = resume
			s.log.Debug("throttle: stopped ffmpeg", "ahead", ahead, "resumeAt", resume)
			return
		}
		if ahead > max(2*limit, limit+8) || backlogHard {
			s.stopForLeadLocked(r, ahead)
		}
	case r.paused && ((ahead <= limit/2 && !backlogOver) || (starved && !backlogHard) || (subtitlePending && !backlogOver)):
		if err := r.proc.Resume(); err == nil {
			r.paused = false
			s.log.Debug("throttle: resumed ffmpeg", "ahead", ahead, "backlogBytes", r.dashBacklogBytes, "starved", starved, "subtitleWant", want)
		}
	}
}

// subtitleDemandTTL is how long a text subtitle request keeps pulling the
// encoder after it was last asked. AVPlayer abandons a subtitle fetch after
// about four seconds and asks again a few seconds later; the demand must
// survive that gap or the throttle pauses the run between attempts.
const subtitleDemandTTL = 15 * time.Second

// subtitleLeadLimit bounds how far ahead of the playhead a text subtitle
// request may pull the encoder: twice the copy read-ahead. AVPlayer usually
// asks for subtitles a few segments past its video, but after recovering
// from a stall it requests every subtitle fragment it can (up to 65
// segments past its video in the field). An unbounded window would let one
// request for the last fragment remux or encode the rest of the title.
func (s *Session) subtitleLeadLimit() int {
	limit := s.aheadLimit()
	if s.m != nil && s.m.opts.maxAhead > 0 && s.segDur > 0 {
		if n := int(s.m.opts.maxAhead / s.segDur); n > limit {
			limit = n
		}
	}
	return 2 * limit
}

// subtitleDemandLocked is the segment a waiting text subtitle request needs
// the encoder producing track to reach, or -1. Subtitle fragments are cut
// from the cues the playback ffmpeg reads with the video, so a subtitle
// request past the encoder's throttled lead is answered only once the
// encoder gets there. The demand belongs to the video rendition the player
// was on when it asked: a run producing another rendition (a probe, or the
// rendition being replaced) is never steered by it, and a rendition switch
// ends it. It ends too once the wanted segment exists.
func (s *Session) subtitleDemandLocked(track int) int {
	if s.subtitleWantAt.IsZero() || time.Since(s.subtitleWantAt) > subtitleDemandTTL {
		return -1
	}
	if track != s.subtitleTrack || track != s.wantTrack || track < 0 || track >= len(s.done) {
		return -1
	}
	if s.subtitleWant <= s.lastReq || s.subtitleWant > s.lastReq+s.subtitleLeadLimit() || s.done[track][s.subtitleWant] {
		return -1
	}
	return s.subtitleWant
}

// subtitleKeepLocked is the range of a rendition that pruning keeps for the
// last text subtitle request, whether or not that request still waits: the
// segments between the playhead and the subtitle's segment. Where ffmpeg
// cannot be paused, the throttle stops a run once it has answered the
// request; without this the far-ahead eviction deleted the segments it had
// just produced, and the video requests that reached them restarted the
// encoder to produce them again. It is bounded like the demand itself
// (subtitleLeadLimit) and follows the playhead, not a timer.
func (s *Session) subtitleKeepLocked() (track, from, to int) {
	if s.subtitleWantAt.IsZero() || s.subtitleTrack != s.wantTrack || s.subtitleWant <= s.lastReq || s.subtitleWant > s.lastReq+s.subtitleLeadLimit() {
		return -1, 0, -1
	}
	return s.subtitleTrack, s.lastReq + 1, s.subtitleWant
}

// leadLimitLocked is the throttle window in segments past the playhead for
// a run producing track, stretched to a waiting subtitle request.
func (s *Session) leadLimitLocked(track int) int {
	limit := s.aheadLimit()
	if want := s.subtitleDemandLocked(track); want-s.lastReq > limit {
		limit = want - s.lastReq
	}
	return limit
}

// stopForLeadLocked stops a run that got ahead of the playhead and resumes
// inside the throttle window, not at the encoder head.
func (s *Session) stopForLeadLocked(r *run, ahead int) {
	resume := s.lastReq + s.aheadLimit()
	if r != nil && r.next() < resume {
		resume = r.next()
	}
	if resume < 0 {
		resume = 0
	}
	s.stopRunForLocked("lead cap")
	s.resumeAt = resume
	s.log.Info("transcode lead capped", "ahead", ahead, "playhead", s.lastReq, "resumeAt", resume)
}

// leadOverLocked reports that this run has published past the throttle window.
func (s *Session) leadOverLocked(r *run) bool {
	if s.archiveInput || s.m == nil || s.m.opts.maxAhead <= 0 || s.segDur <= 0 || r == nil || r.produced == 0 {
		return false
	}
	return r.maxDone-s.lastReq > s.leadLimitLocked(r.track)
}

// aheadLimit is how many segments ffmpeg may run ahead of the player.
func (s *Session) aheadLimit() int {
	if s.speculative {
		return 2
	}
	if !s.liveInput {
		// The owner's throttle distance applies to non-live encodes and copies alike.
		if seconds := s.m.throttleSeconds.Load(); seconds > 0 && s.segDur > 0 {
			return max(4, int(time.Duration(seconds)*time.Second/s.segDur))
		}
		// Encoders compete at normal priority while playback needs media. Once
		// four segments are ready the reversible pause/resume throttle yields
		// the CPU until only two remain. Renicing a running child back from 5
		// to 0 requires privileges on Unix; never strand playback at nice 5.
		// Copies retain the owner's larger read-ahead and background priority.
		if s.decision.EncodesVideo(s.info) {
			return 4
		}
	}
	limit := int(s.m.opts.maxAhead / s.segDur)
	if limit < 4 {
		limit = 4
	}
	return limit
}

// pruneLocked deletes finished segments well behind the playhead (and, when
// throttling bounds the encoder, stale ones far ahead of it) to bound disk
// use. The playhead is the client's oldest outstanding fetch inside the
// restart window, advanced as those segments are delivered. A prefetch of
// the encoder's newest segment does not move it, so the segment the client
// is still waiting on is not evicted to make room for the encoder head.
func (s *Session) pruneLocked() {
	if s.archiveInput || s.m.opts.keepBehind <= 0 {
		return
	}
	behind := int(s.m.opts.keepBehind / s.segDur)
	farAhead := -1
	if s.m.opts.maxAhead > 0 {
		farAhead = 2*s.aheadLimit() + 8
	}
	// The current run's own lead is never stale. A copy that resumes from a
	// throttle pause can publish far past the window in one poll (its
	// source refilled while it was stopped), and the throttle pauses it
	// only after that batch. Evicting the far end of that batch left holes
	// the paused run had already passed and would not write again: video
	// fetched them again with a restart, while a subtitle fragment for a
	// hole waited until the player reached it (AVPlayer then stalled).
	// A source fast enough to remux minutes per poll still meets a ceiling
	// for disk use, twice the far-ahead window: past it the eviction applies
	// as before. The ceiling reaches at least as far as a text subtitle
	// request may pull the encoder (subtitleLeadLimit), or a transcode's
	// short window deleted the segments that request had just waited for.
	leadTrack, leadFrom, leadTo := -1, 0, -1
	if r := s.cur; r != nil && !r.stopped && r.produced > 0 && farAhead >= 0 {
		ceiling := max(2*farAhead, s.subtitleLeadLimit())
		leadTrack, leadFrom, leadTo = r.track, max(r.startSeg, s.lastReq), min(r.maxDone, s.lastReq+ceiling)
		if leadTrack < 0 || leadTrack >= len(s.done) {
			leadTrack = 0
		}
	}
	keepTrack, keepFrom, keepTo := s.subtitleKeepLocked()
	for t, done := range s.done {
		if s.total == 0 && !s.isDASH() {
			s.listedLocked(t) // keep pruned segments in the EVENT playlist
		}
		for n := range done {
			if t == 0 && n < replayOpeningCount && s.replayKey != ([32]byte{}) {
				continue
			}
			if t == leadTrack && n >= leadFrom && n <= leadTo {
				continue
			}
			if t == keepTrack && n >= keepFrom && n <= keepTo {
				continue
			}
			if n < s.lastReq-behind || (farAhead >= 0 && n > s.lastReq+farAhead) {
				if err := os.Remove(s.trackSegPath(t, n)); err == nil || errors.Is(err, os.ErrNotExist) {
					delete(done, n)
				}
			}
		}
	}
}

// startRunLocked stops the current run and starts ffmpeg at segment seg.
func (s *Session) traceOn() bool {
	return s != nil && s.log != nil && s.m != nil && s.m.opts.tracePlayback
}

// PrimeOpening starts the admitted segment if the player has yet to demand
// any rendition. A real seek or encoder retirement keeps its normal priority.
func (s *Session) PrimeOpening() {
	s.primeOpening(nil)
}

// ScheduleOpeningPrime waits only for rendition selection. Encoder startup
// continues in the background while the playback plan is built.
func (s *Session) ScheduleOpeningPrime() {
	selected := make(chan struct{})
	go s.primeOpening(selected)
	<-selected
}

func (s *Session) primeOpening(selected chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	prime := s.selectOpeningPrimeLocked()
	if selected != nil {
		close(selected)
	}
	if !prime {
		return
	}
	if err := s.tryStartRunForLocked(s.startupSegment, false, "prime opening"); err != nil {
		s.primedOpeningRendition = ""
		if err != errStartSuperseded {
			s.log.Debug("opening segment prime deferred to player", "segment", s.startupSegment, "err", err)
		}
	}
}

func (s *Session) selectOpeningPrimeLocked() bool {
	if s.closed || s.liveInput || s.cur != nil || s.runSeq != 0 || (!s.adaptiveHLS && s.sdrFallback != "") {
		return false
	}
	if !s.adaptiveHLS && len(s.rungs) > 1 && !s.decision.EncodesVideo(s.info) {
		// A copy ladder needs the client to select its rendition.
		return false
	}
	if s.adaptiveHLS {
		rungs, _ := s.adaptiveRungsLocked()
		if len(rungs) == 0 || (len(rungs) > 1 && !s.decision.EncodesVideo(s.info)) {
			return false
		}
		opening := AdaptiveOpeningRungs(rungs)[0]
		track := slices.IndexFunc(s.rungs, func(r rung) bool { return r.id == opening.ID })
		if track < 0 {
			return false
		}
		s.wantTrack = track
		s.primedOpeningRendition = opening.ID
	}
	return true
}

// PrimedOpeningRenditionID reports the selected rendition for the opening prime.
func (s *Session) PrimedOpeningRenditionID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.primedOpeningRendition
}

// startRunForLocked starts a run and, when playback tracing is on, records why.
func (s *Session) startRunForLocked(seg int, bigProbe bool, reason string) error {
	err := s.tryStartRunForLocked(seg, bigProbe, reason)
	if err == errStartSuperseded {
		return nil // The newer run owns this session's encoder.
	}
	return err
}

func (s *Session) tryStartRunForLocked(seg int, bigProbe bool, reason string) error {
	s.traceCause = reason
	return s.startRunLocked(seg, bigProbe)
}

func (s *Session) tryStartRunWithDemandLocked(ctx context.Context, seg int, bigProbe bool, reason string) error {
	s.traceCause = reason
	return s.startRunWithDemandLocked(ctx, seg, bigProbe, true)
}

// stopRunForLocked stops the current run and, when playback tracing is on, records why.
func (s *Session) stopRunForLocked(reason string) {
	s.traceStop = reason
	s.stopRunLocked()
}

func (s *Session) startRunLocked(seg int, bigProbe bool) error {
	return s.startRunWithDemandLocked(context.Background(), seg, bigProbe, false)
}

func (s *Session) startRunWithDemandLocked(ctx context.Context, seg int, bigProbe, demand bool) error {
	runRequested := time.Now()
	s.liveRecovering = false
	cause := s.traceCause
	s.traceCause = ""
	if s.closed {
		return errors.New("transcode: session closed")
	}
	if s.stoppedAt.Load() != 0 {
		s.sessionExhausted = true
		s.inputFailed = true
		s.retireSessionAsync()
		return errSessionStopped
	}
	if s.headerRecovering || s.retryRecovering {
		return nil
	}
	if s.sessionExhausted || (!s.liveInput && s.totalFailures >= maxSessionFailures) {
		s.sessionExhausted = true
		s.inputFailed = true
		return errSessionExhausted
	}
	if errors.Is(s.failErr, errHardwareDevice) {
		return s.failErr
	}
	if s.inputFailed {
		return errInputExhausted
	}
	if !s.liveInput && s.segFailures[seg] >= maxSegmentFailures {
		s.inputFailed = true
		return errSegmentExhausted
	}

	if s.pauseReleased && !demand {
		return errPauseDraining
	}
	if !s.adaptiveHLS && !s.pauseReleased {
		s.encoder.decisionEncoding(s.decision.EncodesVideo(s.info))
	}
	// Software renditions can briefly overlap while the replacement publishes.
	// Hardware handoffs drain first, even when there is spare device capacity.
	s.stopHandoffLocked()
	hw := s.hardware()
	next := s.runPlanLocked(seg).decision
	mayUseHardware := !s.forceCPU && (runSpec{Decision: next, Info: s.info, Accel: hw.hw, Features: hw.feat}).usesHW()
	overlap := !s.serialRungs && !mayUseHardware && s.cur != nil && !s.cur.hw && !s.cur.rtx &&
		!s.cur.finished && !s.cur.stopped && s.cur.track != s.wantTrack && len(s.rungs) > 1 && !s.liveInput
	if overlap {
		s.handoff = s.cur
		s.handoffAt = time.Now()
		s.cur = nil
		if s.handoff.paused {
			if s.handoff.proc.Resume() == nil {
				s.handoff.paused = false
			}
		}
	} else {
		s.stopRunLocked()
	}
	started := false

	// This start replaces any throttle resume. Clear it before waiting on
	// the old process: a collector can take the lock during that wait and
	// would otherwise start the old lead as a second run.
	s.resumeAt = -1
	// Reserve this transition before dropping the lock. A later seek or swap
	// supersedes it; only the newest transition may start another encoder.
	s.runSeq++
	sequence := s.runSeq
	s.pendingStart, s.pendingSegment, s.pendingTrack = true, seg, s.wantTrack
	defer func() {
		if sequence == s.runSeq {
			if !started && s.cur == nil && s.handoff != nil {
				s.cur = s.handoff
				s.handoff = nil
			}
			s.pendingStart = false
			s.broadcastLocked()
		}
	}()
	for s.reaping != nil || s.starting != nil {
		barrier := s.reaping
		if s.starting != nil {
			barrier = s.starting
		}
		var canceled <-chan struct{}
		if s.encoder != nil {
			canceled = s.encoder.cancel
		}
		s.mu.Unlock()
		select {
		case <-barrier:
		case <-canceled:
		}
		s.mu.Lock()
		if err := s.startOwnershipLocked(sequence, seg); err != nil {
			return err
		}
		if s.reaping == barrier {
			s.reaping = nil
		}
		if s.starting == barrier {
			s.starting = nil
		}
	}
	// Only a restart at the very start that just published nothing is
	// moved past it. An earlier start (a seek back, another rung) has
	// media ahead of it; moving it to the hole would replay the empty
	// run and trip the cap for a segment that exists.
	if s.emptyRuns > 0 && s.emptyAt >= 0 && seg == s.emptyAt {
		s.log.Info("skipping restart at empty segment", "segment", seg, "advance", s.emptyAt+1, "emptyRestarts", s.emptyRuns)
		seg = s.emptyAt + 1
	}
	if s.total > 0 && seg >= s.total {
		if s.emptyRuns > 0 && s.lastReal >= 0 {
			s.endSeg = s.lastReal
			return nil
		}
		seg = s.total - 1
	}
	if seg < 0 {
		seg = 0
	}
	accel := hw.hw
	if s.forceCPU {
		accel = core.HWAccel{Name: AccelNone}
	}
	rp := s.runPlanLocked(seg)
	s.prepareRTXRunLocked(&rp, seg)
	if (s.softSubtitleStream != nil || len(s.textSubtitleStreams) > 0) && enhancementSelected(rp.decision) {
		// The native enhancement process cannot expose a second output from
		// its input. Use the regular encoder for this session's selected track.
		s.fallbackRTXLocked("selected soft subtitle requires a shared encoder output", seg)
		rp.decision = s.trackDecisionLocked(s.wantTrack)
	}
	if s.info.Video() != nil && !rp.decision.VideoCopy && s.videoTranscodingOff() {
		return ErrVideoTranscodingDisabled
	}
	s.boundHLSRateLocked(&rp)
	if s.sourceLimitKbps > 0 && rp.decision.EncodesVideo(s.info) {
		rp.rate = boundedHLSRate(s.info, rp.decision, rp.rate, s.sourceLimitKbps, s.hlsPeakWindowLocked())
	}
	s.seekRampSeg = -1
	rampClock := len(s.rungs) <= 1 && s.plan != nil && s.plan.rampSegs > 0
	spec := runSpec{
		ArchiveInput:         s.archiveInput,
		ArchiveTrim:          s.archiveTrim,
		ArchiveRetuned:       s.openArchiveRange != nil,
		MeasuredArchive:      s.measuredArchive,
		SoftwareDecode:       s.softwareDecode,
		HealTimestamps:       s.healTimestamps,
		CopyOrigin:           s.copyOrigin,
		CopyOriginLead:       s.copyOriginLead,
		AuthoredTimeline:     len(s.rungs) > 1 || (s.plan != nil && s.plan.rampSegs > 0),
		RampClock:            rampClock,
		SilenceAudio:         s.silenceAudio,
		NormalizeNegativeDTS: s.normalizeNegativeDTS,
		KeepSourceRecord:     s.keepSourceRecord,
		RTXTimeline:          s.rtxTimeline,
		AudioGainDB:          s.audioMatch.gain,
		LiveKeyframeOpening:  s.liveKeyframeOpening && (s.runSeq == 1 || (seg == 0 && !rp.decision.VideoCopy)),
		LiveInput:            s.liveInput,
		LiveFromBacklog:      s.liveFromBacklog,
		LoopInput:            s.loopInput,
		InputHeaders:         s.inputHeaders,
		Input:                s.input,
		Info:                 s.info,
		SubtitleDir:          s.dir,
		Decision:             rp.decision,
		Start:                s.segStart(seg),
		SegDur:               rp.hlsDur,
		StartSeg:             seg,
		Dir:                  s.runDirLocked(),
		Playlist:             fmt.Sprintf("run-%d.m3u8", s.runSeq),
		InitName:             fmt.Sprintf("init-%d.mp4", s.runSeq),
		AudioConfigName:      fmt.Sprintf("adts-%d.aac", s.runSeq),
		Accel:                accel,
		Features:             s.featuresForLocked(hw),
		BigProbe:             bigProbe,
		InBandHeaders:        (s.forceCPU || rampClock || s.sourceLimitKbps > 0) && s.container == ContainerFMP4,
		Protocol:             s.proto,
		FastStart:            rp.fastStart,
		Rate:                 rp.rate,
	}
	if s.adaptiveHLS {
		spec.AdaptiveHLS = true
		spec.AdaptiveCopyDecodeLead = s.adaptiveCopyDecodeLead
		rung := s.rungs[s.wantTrack]
		spec.AdaptiveHEVCLevel = rung.hevcLevel
		spec.LowLatencyHEVC = s.coldSourceOpening && rung.height > 0 && rung.height <= 480
	}
	if spec.Decision.VideoCodec == s.qsvCodec && spec.Rate.Quality == s.qsvQuality {
		spec.QSVMode = s.qsvMode
	}
	// Live reconnects continue under the init produced by the first run.
	if !s.liveInput {
		s.normalizeNegativeDTS = false
	}
	s.silenceAudio = false
	if s.softSubtitleStream != nil && s.softSubtitleInputIndex >= 0 {
		spec.SoftSubtitleIndex = s.softSubtitleInputIndex
		var pathErr error
		spec.SoftSubtitlePath, pathErr = filepath.Abs(filepath.Join(s.dir, fmt.Sprintf("subtitle-%d.ass", s.runSeq)))
		if pathErr != nil {
			return pathErr
		}
	}
	spec.TextSubtitlePaths = make(map[int]string)
	for _, index := range s.textSubtitleStreams {
		if track := findStream(s.info, index, "subtitle"); track != nil && !track.External && IsTextSubtitle(track.Codec) {
			path, err := filepath.Abs(filepath.Join(s.dir, fmt.Sprintf("text-%d-%d.ass", index, s.runSeq)))
			if err != nil {
				return err
			}
			spec.TextSubtitlePaths[index] = path
		}
	}
	if s.liveInput {
		// A live source cannot seek back to the session's elapsed time.
		// Its new transport clock is signalled by an HLS discontinuity.
		spec.Start = 0
	}
	// This short encode only primes a copy session. Keep its UHD Main10
	// input off Radeon VCN even if it arrives before any competing run.
	if rp.mode == ModeFastStart && s.decision.VideoCopy && !spec.Decision.VideoCopy &&
		amdVAAPIUHDHEVC(spec.Accel, spec.Info.Video()) {
		spec.SoftwareDecode = true
	}
	s.m.guardDecode(&spec, s.releaseID)
	if s.container == ContainerFMP4 && !s.isDASH() {
		scope, retained := s.clockLocked(seg, s.wantTrack)
		if video := retained["vide"]; video.scale <= math.MaxInt32 &&
			(spec.Decision.EncodesVideo(s.info) || s.input == s.fmp4Inits[scope].input) {
			spec.VideoTimescale = video.scale
		}
		if audio := retained["soun"]; spec.encodesAudio() && !spec.SilenceAudio &&
			canEncodeAudioRate(spec.Decision.AudioCodec, int(audio.scale)) {
			spec.Decision.AudioSampleRate = int(audio.scale)
		}
		for scope, init := range s.fmp4Inits {
			if init.reset && scope.track == s.wantTrack && scope.from > seg &&
				(rp.planEnd < 0 || scope.from < rp.planEnd) {
				rp.planEnd = scope.from
			}
		}
	}
	if s.container == ContainerMatroska {
		spec.InitName = fmt.Sprintf("header-%d.mkv", s.runSeq)
	}
	if rp.decision.EncodesVideo(s.info) {
		spec.Target = s.contract
		if s.sourceLimitPicture != nil {
			spec.Target = s.sourceLimitPicture
		}
		spec.PictureCrop = s.inputCrop
	}
	var dr *dashRun
	if s.isDASH() {
		spec.Dir = filepath.Join(s.dir, fmt.Sprintf("run-%d", s.runSeq))
		spec.Playlist = "manifest.mpd"
		spec.ChunkDur = dashChunkDuration
		if spec.ChunkDur > s.segDur/2 {
			spec.ChunkDur = s.segDur / 2
		}
		if s.plan != nil && spec.Decision.EncodesVideo(s.info) {
			// A keyframe-planned DASH session (copy primary) may run an
			// encoded lower rung or failover re-encode; force keyframes at
			// the plan's boundaries so every rendition shares the MPD's
			// SegmentTimeline.
			end := s.total
			if end-seg > maxForcedKeySegments {
				end = seg + maxForcedKeySegments
				rp.planEnd = end
			}
			origin := time.Duration(0)
			if len(inputTimestampArgs(spec)) == 0 {
				origin = spec.Start
			}
			for k := seg + 1; k <= end && k < s.total; k++ {
				spec.KeyTimes = append(spec.KeyTimes, s.segStart(k)-origin)
			}
		}
		// The muxer produces video (the wanted rung) then audio; map
		// those to their session tracks.
		var mapping []int
		if s.info.Video() != nil {
			mapping = append(mapping, s.wantTrack)
		}
		if findStream(s.info, spec.Decision.AudioStream, "audio") != nil {
			at := s.audioTrackLocked()
			if at < 0 {
				at = len(mapping)
			}
			mapping = append(mapping, at)
		}
		dr = newDASHRun(spec.Dir, mapping, s.base, s.segDur, s.total, seg)
		if s.plan != nil {
			plan, base := s.plan, s.base // boundaries never change after StartHLS
			for _, tr := range dr.tracks {
				tr.sl.index = func(t time.Duration) int { return plan.IndexAt(t - base) }
			}
		}
	}
	var cr *chunkRun
	if s.chunkedLocked(spec.Decision) {
		spec.ChunkDir = filepath.Join(spec.Dir, fmt.Sprintf("c-%d", s.runSeq))
		spec.ChunkCut = chunkCutFor(s.segDur)
		if spec.Decision.EncodesVideo(s.info) && s.measuredMKV {
			// Reuse every advertised boundary when a replacement needs
			// encoding. After the measured prefix, start a new cadence.
			end := min(len(s.measuredMKVCuts), seg+maxForcedKeySegments)
			origin := spec.Start
			if len(inputTimestampArgs(spec)) != 0 {
				origin = 0
			}
			for k := seg + 1; k <= end; k++ {
				spec.KeyTimes = append(spec.KeyTimes, s.segStart(k)-origin)
			}
			for at := s.segStart(end) + s.segDur; len(spec.KeyTimes) < maxForcedKeySegments && at < s.info.Duration; at += s.segDur {
				spec.KeyTimes = append(spec.KeyTimes, at-origin)
			}
		} else if spec.Decision.EncodesVideo(s.info) {
			// Force keyframes at the plan's boundaries (through the one
			// the run stops at), in the run's output clock.
			end := rp.planEnd
			if end < 0 || end > s.total {
				end = s.total
			}
			if end-seg > maxForcedKeySegments {
				end = seg + maxForcedKeySegments
				rp.planEnd = end
			}
			origin := time.Duration(0)
			if len(inputTimestampArgs(spec)) == 0 {
				origin = spec.Start // output timestamps count from -ss
			}
			for k := seg + 1; k <= end && k < s.total; k++ {
				spec.KeyTimes = append(spec.KeyTimes, s.segStart(k)-origin)
			}
		}
		sl := newSlotter(s.base, s.segDur, s.total, seg)
		plan, base := s.plan, s.base // boundaries never change after StartHLS
		// Chunk times are title time. The Matroska muxer adds -ss plus the
		// 10s origin, and mkvChunkStart removes only the origin, so the
		// playlist index matches -ss and -segment_start_number. A run-relative
		// clock would pile every chunk onto the run's first segment.
		if plan != nil {
			sl.index = func(t time.Duration) int { return plan.IndexAt(t - base) }
		}
		cr = &chunkRun{dir: spec.ChunkDir, container: s.container,
			initPath: filepath.Join(spec.Dir, spec.InitName), startAt: spec.Start, sl: sl}
		if s.container == ContainerMPEGTS && spec.Start > 0 {
			cr.tsBoundary = &tsDiscontinuity{needVideo: s.info.Video() != nil, needAudio: findStream(s.info, spec.Decision.AudioStream, "audio") != nil}
		}
	}
	r := &run{
		releaseID:   s.releaseID,
		reason:      cause,
		chunks:      cr,
		seq:         s.runSeq,
		startSeg:    seg,
		spec:        spec,
		hw:          spec.usesHW(),
		maxDone:     -1,
		leadDone:    -1,
		dashDiskSeg: -1,
		stderr:      newTailBuffer(40),
		started:     time.Now(),
		dash:        dr,
		mode:        rp.mode,
		planEnd:     rp.planEnd,
		track:       s.wantTrack,
	}
	// Upstream builds can have scale_vt as their only tone-map route. Give
	// the existing decode capability cache the same bounded wait as argv
	// construction before rejecting a cold VideoToolbox graph.
	preflight := spec
	preflight.waitDecode = spec.Accel.Name == AccelVideoToolbox && spec.Decision.ToneMap
	if err := graphFailure(preflight); err != nil {
		return s.reportGraphLocked(err)
	}
	if spec.AdaptiveHLS && spec.Decision.EncodesVideo(s.info) && spec.Decision.VideoCodec == "hevc" {
		if enc, _ := spec.videoEncoder(); enc == "libx264" {
			return errors.New("transcode: adaptive HEVC rendition requires a compatible HEVC encoder")
		}
	}
	if spec.Decision.EncodesVideo(s.info) && !s.hevcFallbackWarned {
		// Caller holds s.mu (startRunLocked), guarding hevcFallbackWarned.
		s.hevcFallbackWarned = warnVideoEncoderFallback(s.log, spec.Decision.VideoCodec, spec.Accel, spec.Features)
	}
	var args []string
	runLog := s.log.With("run", r.seq)
	var pp progressParser
	lastLog := time.Time{}
	stdout := &lineWriter{fn: func(l string) {
		p, ok := pp.line(l)
		if !ok {
			return
		}
		// Never take s.mu here: Stop holds it while waiting for ffmpeg to
		// exit, and exit waits for this pipe to drain.
		r.progressMu.Lock()
		firstLiveFrame := spec.LiveInput && p.Frame > 0 && r.progress.Frame == 0
		if p.OutTime > 0 && !r.outTimeSeen {
			r.outTimeSeen = true
			if r.spec.Start > 0 && p.OutTime < r.spec.Start/2 {
				r.outTimeRelative = true
			}
		}
		r.progress = p
		r.progressMu.Unlock()
		interval := 15 * time.Second
		if s.traceOn() {
			interval = time.Second
		}
		if firstLiveFrame || time.Since(lastLog) > interval {
			lastLog = time.Now()
			runLog.Debug("ffmpeg progress", "frame", p.Frame, "outTime", p.OutTime, "speed", p.Speed, "fps", p.FPS)
		}
	}}
	corruption := newDecodeCorruption()
	stderr := &lineWriter{fn: func(l string) {
		if manifest, _, ok := pceSeekInput(spec); ok {
			l = strings.ReplaceAll(l, manifest, "[source]")
		}
		l = redactRTXLine(l, spec.Input, spec.commandHeaders())
		if strings.Contains(strings.ToLower(l), "resize: ngx-vsr ") {
			r.rtxConfirmed.Store(true)
		}
		corruption.observe(l)
		r.stderr.add(l)
		runLog.Debug("ffmpeg", "line", l)
	}}
	encoding := s.decision.EncodesVideo(s.info) || rp.mode != ModeCopy || s.wantTrack != 0
	if s.adaptiveHLS {
		encoding = rp.decision.EncodesVideo(s.info)
	}
	resuming := s.pauseReleased
	if resuming {
		if err := s.reservePausedRunLocked(ctx, sequence, seg, encoding); err != nil {
			return err
		}
		defer func() {
			if sequence == s.runSeq {
				if !started {
					s.pauseRunLocked()
				} else {
					// Clients can request data before their next playing report.
					// Give that new demand a full pause interval.
					if s.pausedAt.Load() != 0 {
						s.pausedAt.Store(s.m.now().UnixNano())
					}
				}
			}
		}()
	}
	if s.adaptiveHLS && encoding {
		// Reserve under the same manager lock that admits other viewers.
		// runWork takes over the charge until the process and stop fence drain.
		if !resuming {
			if err := s.reserveMediaRunLocked(ctx, sequence, seg, demand); err != nil {
				return err
			}
		}
		defer func() {
			s.encoder.encoding.Store(false)
			if s.encoder.runs.Load() == 0 {
				s.m.mu.Lock()
				s.m.notifySlotsLocked()
				s.m.mu.Unlock()
			}
		}()
	}
	work, err := s.encoder.runWork(encoding)
	if err != nil {
		if ownershipErr := s.startOwnershipLocked(sequence, seg); ownershipErr != nil {
			return ownershipErr
		}
		return err
	}
	r.watchWork, r.stopWork = work[0], work[1]
	var hintWork *encoderWork
	if s.m.opts.onRunStart != nil {
		reserved, reserveErr := s.encoder.reserve(1)
		if reserveErr != nil {
			r.watchWork.finish()
			r.stopWork.finish()
			work[2].finish()
			if ownershipErr := s.startOwnershipLocked(sequence, seg); ownershipErr != nil {
				return ownershipErr
			}
			return reserveErr
		}
		hintWork = reserved[0]
	}
	starting := make(chan struct{})
	s.starting = starting
	rtxConfig, runDir, inputLease := s.rtxConfig, s.dir, s.inputLease
	var stopping <-chan struct{}
	if s.encoder != nil {
		stopping = s.encoder.cancel
	}
	openArchiveRange := s.openArchiveRange
	hint := s.m.opts.onRunStart
	hintEnd := spec.Start + 2*s.segDur
	if s.openingNote.shortened && seg == s.startupSegment {
		// Fetch the opening GOPs before competing for provider connections
		// with bytes beyond the shortened opening.
		if next := s.segStart(seg + 2); next > spec.Start {
			hintEnd = min(hintEnd, next)
		}
	}
	s.mu.Unlock()
	var proc Process
	if openArchiveRange != nil {
		ctx, cancel := stopContext(stopping)
		input, openErr := openArchiveRange(ctx, spec.Start)
		cancel()
		err = openErr
		if err == nil {
			spec.Input, spec.ArchiveTrim = input.URL, input.Trim
			if input.Release != nil {
				r.releaseArchiveInput = sync.OnceFunc(input.Release)
			}
			if !validArchiveInput(spec.Input) {
				err = core.ErrEncoderInputUnverified
			}
		} else {
			var provider *core.ProviderConnectionCapError
			switch {
			case errors.As(openErr, &provider):
				err = fmt.Errorf("archive input admission: %w", provider)
			case errors.Is(openErr, core.ErrStreamLimit):
				err = fmt.Errorf("archive input admission: %w", core.ErrStreamLimit)
			default:
				// Keep upstream URLs and credentials out of startup diagnostics.
				err = errInputExhausted
			}
		}
	}
	if err == nil {
		spec.InputScopeHeaders, err = encoderScopeHeaders(inputLease, spec.Input)
	}
	if err == nil {
		// Scoped headers are available only after the lease is opened. They
		// may make a previously valid bounded AAC seek unsuitable.
		err = graphFailure(spec)
	}
	runHW := hw
	var finishTone func(Process)
	if err == nil {
		finishTone = s.m.admitVAAPIToneFor(runHW, &spec, s.id)
		if spec.vaapiToneDecision != nil && spec.vaapiToneDecision.Route == "unavailable" {
			s.m.recordVAAPIToneFor(runHW, spec.vaapiToneDecision, s.log, &s.vaapiToneLogged)
			if spec.vaapiToneDecision.contended {
				err = ErrVAAPIToneCapacity
			} else {
				err = graphFailure(spec)
			}
		}
	}
	if err == nil {
		if !spec.ArchiveInput && needsCopyKeyframe(spec) {
			probeCtx, cancelProbe := stopContext(stopping)
			spec.SeekFrom, spec.HasSeekFrom = s.m.copyKeyframeBeforeFor(probeCtx, runHW.ffprobe, spec)
			cancelProbe()
		}
		args = buildArgs(spec)
		r.spec = spec
		err = os.MkdirAll(spec.Dir, 0o755)
	}
	if err == nil && spec.ChunkDir != "" {
		err = os.MkdirAll(spec.ChunkDir, 0o755)
	}
	if err == nil && hint != nil {
		go func() {
			defer hintWork.finish()
			hint(spec.Input, spec.Start, hintEnd)
		}()
	} else {
		hintWork.finish()
	}
	launchStarted := time.Now()
	var hardwareWait time.Duration
	if err == nil && enhancementSelected(spec.Decision) {
		proc, args, err = s.m.startRTXRun(spec, rtxConfig, runDir, stdout, stderr)
		if err != nil && proc == nil {
			s.mu.Lock()
			if !s.closed && sequence == s.runSeq && (s.encoder == nil || !s.encoder.isSealed()) {
				s.fallbackRTXLocked(err.Error(), seg)
				spec.Decision = s.trackDecisionLocked(s.wantTrack)
				r.spec = spec
				args = buildArgs(spec)
				err = nil
			}
			s.mu.Unlock()
		} else if err == nil {
			r.rtx, r.hw = true, true
		}
	}
	if err == nil && proc == nil && spec.MeasuredArchive {
		ctx, cancel := stopContext(stopping)
		proc, args, err = s.m.startArchiveRunFor(ctx, runHW.ffmpeg, spec, runDir, stdout, stderr)
		cancel()
	} else if err == nil && proc == nil {
		args, r.previewTap = s.m.appendPreviewTap(spec, args, sequence)
		launchCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		go func() {
			select {
			case <-stopping:
				cancel()
			case <-launchCtx.Done():
			}
		}()
		start := func() (Process, error) {
			return startHardwareCommand(launchCtx, s.m.runner, Command{Path: runHW.ffmpeg, Args: args, Dir: runDir, Stdout: stdout,
				hardwareLoad: spec.hardwareLoad(), hardwareDevice: spec.Accel.Device, hardwareWait: &hardwareWait,
				hardwareRejectedParameters: func() bool { return safeHardwareParameterRetry(spec, r.stderr.String()) },
				Stderr:                     spec.Features.vaapiVulkan.watch(args, stderr), Background: !s.liveInput && !spec.Decision.EncodesVideo(s.info)})
		}
		proc, err = start()
		if errors.Is(err, errVAAPIUHDDecodeBusy) {
			if r.previewTap != nil {
				r.previewTap.finish(nil)
			}
			runLog.Info("Using software decode while the UHD decoder is busy")
			spec.SoftwareDecode = true
			r.spec = spec
			args, r.previewTap = s.m.appendPreviewTap(spec, buildArgs(spec), sequence)
			proc, err = start()
		}
	}
	launchTime := time.Since(launchStarted)
	r.hardwareInit = hardwareInitCheckFor(args)
	if hasHardwareDecode(args) {
		r.decodeCorruption = corruption
		r.decodeInput = trackDecodeInput(spec.Input, inputLease)
	}
	if isNetworkURL(spec.Input) && slices.ContainsFunc(args, func(a string) bool { return strings.Contains(a, "subtitles=filename=") }) {
		r.textBurn = true
		r.burnInput = trackConsumedInput(spec.Input, inputLease)
	}
	if finishTone != nil {
		finishTone(proc)
	}
	if proc == nil && r.releaseArchiveInput != nil {
		r.releaseArchiveInput()
	}
	s.encoder.fenceProcess(proc, work[2])
	err = redactScopedCommandError(err, spec)
	s.mu.Lock()
	if s.starting == starting {
		s.starting = nil
	}
	close(starting)
	ownershipErr := s.startOwnershipLocked(sequence, seg)
	if proc != nil {
		s.encoder.markStarted()
	}
	if err != nil || ownershipErr != nil || proc == nil {
		if r.previewTap != nil {
			r.previewTap.finish(nil)
		}
		if proc != nil {
			s.reapUnpublishedLocked(r, proc)
		} else {
			r.removeMuxOutput()
			r.watchWork.finish()
			r.stopWork.finish()
		}
		if ownershipErr != nil {
			return ownershipErr
		}
		if err != nil {
			s.noteEncoder(false, args)
			return fmt.Errorf("transcode: start ffmpeg: %w", err)
		}
		return errors.New("transcode: runner returned no process")
	}
	if r.rtx {
		s.decision.Enhancement = spec.Decision.Enhancement
		s.decision.Enhancement.State = "starting"
		s.decision.Enhancement.Reason = "waiting for enhanced segments from NVEncC/NGX"
	}
	s.m.recordVAAPIToneFor(runHW, spec.vaapiToneDecision, s.log, &s.vaapiToneLogged)
	if s.adaptiveHLS {
		s.adaptiveLastRequest = s.m.now()
	}
	s.preparationLocked("encoder-start", r.track)
	r.proc = proc
	startLog := runLog
	if identity, ok := proc.(core.ProcessIdentity); ok {
		startLog = startLog.With("pid", identity.PID())
	}
	s.cur = r
	started = true
	// A previous run's EOF does not bound the replacement. The copy of a
	// short title can finish before a governor clamp restarts at an earlier
	// segment, and a DASH seek can end on an empty trailing fragment. The
	// new run publishes its own end.
	s.endSeg = -1
	s.deliveredCount = 0
	if s.firstFFmpegAt.IsZero() {
		s.firstFFmpegAt = time.Now()
	}
	if s.info.Video() != nil {
		startLog.Info("ffmpeg started", "segment", seg, "at", spec.Start, "track", r.track, "kind", spec.Decision.Kind,
			"videoCopy", spec.Decision.VideoCopy, "audioCopy", spec.Decision.AudioCopy, "hw", r.hw, "softwareDecode", spec.SoftwareDecode,
			"prepare_ms", launchStarted.Sub(runRequested).Milliseconds(), "gpu_wait_ms", hardwareWait.Milliseconds(),
			"launch_ms", (launchTime - hardwareWait).Milliseconds())
	} else {
		startLog.Info("ffmpeg started", "segment", seg, "at", spec.Start, "track", r.track, "kind", spec.Decision.Kind,
			"audioCopy", spec.Decision.AudioCopy, "prepare_ms", launchStarted.Sub(runRequested).Milliseconds(),
			"gpu_wait_ms", hardwareWait.Milliseconds(), "launch_ms", (launchTime - hardwareWait).Milliseconds())
	}
	if s.traceOn() {
		if cause == "" {
			cause = "unspecified"
		}
		runLog.Info("ffmpeg run", "event", "start", "reason", cause, "segment", seg, "playhead", s.lastReq, "oldest", s.oldestFetchLocked())
	}
	startLog.Debug("ffmpeg args", "args", strings.Join(redactedRTXArgs(args), " "))
	s.noteEncoder(true, args)
	s.watchers.Add(1)
	go s.watch(r)
	s.broadcastLocked()
	return nil
}

// startOwnershipLocked classifies a displaced start before inspecting any
// runner error, which may have been caused by canceling that start.
func (s *Session) startOwnershipLocked(sequence, segment int) error {
	if s.closed || (s.encoder != nil && s.encoder.isSealed()) {
		s.log.Debug("encoder start interrupted", "run", sequence, "segment", segment)
		return errStartInterrupted
	}
	if sequence != s.runSeq {
		s.log.Debug("encoder start superseded", "run", sequence, "replacement", s.runSeq, "segment", segment)
		return errStartSuperseded
	}
	return nil
}

// chunkedLocked reports whether an HLS run producing decision d must cut
// at every keyframe into chunks the session regroups onto the plan
// (chunks.go), because ffmpeg's segmenters cannot be told where to cut:
//   - the plan's boundaries are source keyframes (encodes force keyframes
//     at them);
//   - a copy without a keyframe index: wherever a GOP is longer than a
//     segment, ffmpeg would make fewer segments than the playlist lists.
//     Regrouped, every segment starts on a keyframe (or, inside a GOP
//     longer than a segment, repeats the GOP covering it).
//
// Matroska encodes also use the collector: after a copy-to-encode swap,
// the previous published GOP may extend beyond the nominal boundary.
// The collector removes that already-held media before publishing.
// Other encodes on nominal plans cut at uniform boundaries directly.
func (s *Session) chunkedLocked(d core.Decision) bool {
	if s.measuredMKV {
		return true
	}
	if s.liveInput || s.isDASH() || s.plan == nil || s.info.Video() == nil {
		return false
	}
	return s.plan.shortOpening || s.plan.Keyframed() || d.VideoCopy || s.copyFallback || s.sourceLimitKbps > 0 || s.container == ContainerMatroska
}

// stopRunLocked detaches the current run immediately. Process reaping happens
// outside the session lock and is included in Close's watcher barrier.
func (s *Session) stopRunLocked() {
	s.stopHandoffLocked()
	s.stopCurrentRunLocked()
}

func (s *Session) stopCurrentRunLocked() {
	reason := s.traceStop
	s.traceStop = ""
	r := s.cur
	if r == nil {
		return
	}
	if r.finished {
		for _, path := range r.spec.TextSubtitlePaths {
			s.removals.remove(path)
		}
	}
	if r.finished && r.spec.SoftSubtitlePath != "" {
		s.removals.remove(r.spec.SoftSubtitlePath)
	}
	if s.traceOn() && !r.finished {
		if reason == "" {
			reason = "superseded"
		}
		s.log.Info("ffmpeg run", "event", "stop", "reason", reason, "run", r.seq, "segment", r.startSeg, "maxDone", r.maxDone, "playhead", s.lastReq, "oldest", s.oldestFetchLocked())
	}
	s.cur = nil
	if r.rtx && enhancementSelected(s.decision) {
		s.decision.Enhancement.State = "stopped"
		s.decision.Enhancement.Reason = "enhancement run stopped"
	}
	if !r.finished {
		r.stopped = true
		r.stopReason = reason
		reaped := make(chan struct{})
		previous := s.reaping
		s.reaping = reaped
		stopWork := r.stopWork
		r.stopWork = nil
		proc, pollDisk := r.proc, r.pollDisk
		s.watchers.Add(1)
		go func() {
			defer stopWork.finish()
			defer s.watchers.Done()
			defer close(reaped)
			proc.Stop()
			if stopWork != nil {
				<-proc.Done()
			}
			if r.releaseArchiveInput != nil {
				r.releaseArchiveInput()
			}
			if pollDisk != nil {
				<-pollDisk
			}
			if previous != nil {
				<-previous
			}
		}()
	}
}

// A process returned together with an error, or after seal, still owns both
// pre-reserved tickets. It never publishes segments or starts a fallback.
func (s *Session) reapUnpublishedLocked(r *run, proc Process) {
	reaped := make(chan struct{})
	previous := s.reaping
	s.reaping = reaped
	s.watchers.Add(2)
	go func() {
		defer r.watchWork.finish()
		defer s.watchers.Done()
		<-proc.Done()
		r.removeMuxOutput()
	}()
	go func() {
		defer r.stopWork.finish()
		defer s.watchers.Done()
		defer close(reaped)
		proc.Stop()
		<-proc.Done()
		if r.releaseArchiveInput != nil {
			r.releaseArchiveInput()
		}
		if previous != nil {
			<-previous
		}
	}()
}

func (s *Session) featuresLocked() features {
	return s.featuresForLocked(s.hardware())
}

func (s *Session) featuresForLocked(st *hardwareState) features {
	if s == nil || s.m == nil || st == nil {
		return features{}
	}
	f := st.feat
	f.softwareToneMapOnly = s.softwareToneMapOnly
	if len(s.deniedFilters) == 0 {
		return f
	}
	cloned := f
	cloned.filters = map[string]bool{}
	for name, ok := range f.filters {
		if ok && !s.deniedFilters[name] {
			cloned.filters[name] = true
		}
	}
	return cloned
}

func (s *Session) noteEncoder(started bool, args []string) {
	if s == nil || s.m == nil || s.m.opts.onEncoder == nil {
		return
	}
	s.m.opts.onEncoder(s.id, started, strings.Join(redactedRTXArgs(args), " "))
}

// stopHandoffLocked uses the normal owned stop/reaping path. Close therefore
// drains both processes and their readers through the same lifetime barrier.
func (s *Session) stopHandoffLocked() {
	if s.handoff == nil {
		return
	}
	current := s.cur
	s.cur = s.handoff
	s.handoff = nil
	s.stopCurrentRunLocked()
	s.cur = current
}

func (s *Session) advanceHandoffLocked(r *run) {
	if s.handoff == nil {
		return
	}
	if s.cur == r && r.produced > 0 && r.track >= 0 && r.track < len(s.done) && s.done[r.track][r.startSeg] {
		s.stopHandoffLocked()
		return
	}
	// A failed replacement cannot hold two processes indefinitely. Bound
	// overlap to five seconds and the same small read-ahead as normal playback.
	if time.Since(s.handoffAt) > 5*time.Second {
		s.stopHandoffLocked()
		return
	}
	old := s.handoff
	if !old.paused && old.maxDone-s.lastReq > s.aheadLimit() {
		if old.proc.Pause() == nil {
			old.paused = true
		} else {
			s.stopHandoffLocked()
		}
	}
}
