package transcode

import (
	"fmt"
	"time"
)

// runWatchdog observes actual encoder advancement, not periodic progress
// reports with the same values. A paused encoder is deliberately excluded.
// Its state belongs only to the watch goroutine.
type runWatchdog struct {
	at       time.Time
	frame    int64
	out      time.Duration
	segments int
}

func (w *runWatchdog) check(s *Session, r *run) {
	s.mu.Lock()
	var stop Process
	defer func() {
		s.mu.Unlock()
		if stop != nil {
			stop.Stop()
		}
	}()
	// Reserve half the request budget for a software retry. Progress frames
	// alone do not satisfy DASH startup: a driver may advance forever without
	// publishing a playable fragment. This applies only to the active,
	// unpaused hardware run and is permanently bounded by forceCPU.
	budget := min(s.m.opts.manifestWait, s.m.opts.segmentTimeout) / 2
	timeout := s.m.opts.stallTimeout
	now := time.Now()
	// A text-burn run (libass "subtitles" filter) reads its whole subtitle
	// track from the source before frame 0. While that input still delivers
	// bytes, silence is preloading, not a stall; bounded by burnPreloadGrace.
	burnPreload := r.textBurn && timeout > 0 && r.produced == 0 && time.Since(r.started) < burnPreloadGrace && r.burnInput.flowing(now, timeout)
	if burnPreload {
		r.progressMu.Lock()
		burnPreload = r.progress.Frame == 0
		r.progressMu.Unlock()
	}
	decodeFlowing := r.decodeCorruption != nil && timeout > 0 && r.decodeInput.flowing(now, timeout)
	if s.isDASH() && !s.liveInput && !s.closed && s.cur == r && !r.finished && !r.stopped && !r.stalled && !r.paused && r.hw && !s.forceCPU && !s.inputFailed && r.produced == 0 && !burnPreload && budget > 0 && time.Since(r.started) >= budget {
		select {
		case <-r.proc.Done():
			return
		default:
		}
		err := fmt.Errorf("transcode: hardware DASH startup exceeded %s", budget)
		r.progressMu.Lock()
		frames := r.progress.Frame
		r.progressMu.Unlock()
		coolDownHardwareProcess(r.proc)
		if frames == 0 && decodeFlowing && s.fallbackDecodeLocked(r, stalledDecodeFallback, err.Error()) {
			stop = r.proc
			return
		}
		s.forceCPU = true
		r.stalled = true
		s.log.Warn("hardware encoder failed; falling back to CPU", "run", r.seq, "segment", r.startSeg)
		s.emitTranscodeFallback(r.spec.Accel.Name, "libx264", err.Error())
		r.proc = failedProc{Process: r.proc, err: err}
		stop = r.proc
		return
	}
	if timeout <= 0 || (s.liveInput && r.decodeCorruption == nil) || s.closed || s.cur != r || r.finished || r.stopped || r.stalled {
		return
	}
	r.progressMu.Lock()
	progress := r.progress
	r.progressMu.Unlock()
	// A subtitle request waiting on this run is a client waiting too.
	waiting := decodeFlowing || len(s.inflight) > 0 || s.subtitleDemandLocked(r.track) >= r.next()
	if w.at.IsZero() || !waiting || burnPreload || r.paused || progress.Frame > w.frame || (!decodeFlowing && progress.OutTime > w.out) || r.produced > w.segments {
		w.at = now
		w.frame = progress.Frame
		w.out = progress.OutTime
		w.segments = r.produced
		return
	}
	if now.Sub(w.at) < timeout {
		return
	}
	select {
	case <-r.proc.Done():
		return
	default:
	}
	err := fmt.Errorf("transcode: encoder made no progress for %s", timeout)
	if decodeFlowing && s.fallbackDecodeLocked(r, stalledDecodeFallback, err.Error()) {
		coolDownHardwareProcess(r.proc)
		stop = r.proc
		return
	}
	if s.liveInput {
		return
	}
	r.stalled = true
	s.log.Warn("stalled encoder; restarting", "run", r.seq, "segment", r.next(), "timeout", timeout)
	coolDownHardwareProcess(r.proc)
	r.proc = failedProc{Process: r.proc, err: err}
	stop = r.proc
}

// takeStallRetry caps even short-progress/repeated-stall cycles.
func (s *Session) takeStallRetry(now time.Time) bool {
	kept := s.stallRestarts[:0]
	for _, at := range s.stallRestarts {
		if now.Sub(at) < 2*time.Minute {
			kept = append(kept, at)
		}
	}
	s.stallRestarts = kept
	if len(kept) >= 3 {
		return false
	}
	s.stallRestarts = append(kept, now)
	return true
}

// burnPreloadGrace caps how long a text-burn run may stay frameless while its
// input is still being read.
const burnPreloadGrace = 4 * time.Minute
