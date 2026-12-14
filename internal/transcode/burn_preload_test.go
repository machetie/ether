package transcode

import (
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/braedonsaunders/ether/internal/config"
)

// flowLease models the encoder input scope: flowing = completed writes are
// advancing; held = a write is pending on a reader that stopped reading.
type flowLease struct{ flowing, held atomic.Bool }

func (f *flowLease) EncoderInputFlowingSince(time.Time) bool {
	return f.flowing.Load() || f.held.Load()
}
func (f *flowLease) EncoderInputWroteSince(time.Time) bool { return f.flowing.Load() }

func burnWatchSession(t *testing.T, burn bool, flowing bool, age time.Duration, frames int64) (*Session, *run, *flowLease) {
	t.Helper()
	m := newTestManager(t, newFakeRunner(), config.Transcode{})
	m.opts.stallTimeout = time.Second
	lease := &flowLease{}
	lease.flowing.Store(flowing)
	proc := &fakeProc{done: make(chan struct{}), kill: make(chan struct{})}
	go func() { <-proc.kill; close(proc.done) }()
	t.Cleanup(proc.Stop)
	r := &run{started: time.Now().Add(-age), proc: proc}
	r.progress.Frame = frames
	r.textBurn = burn
	r.burnInput = consumedInput{lease: lease}
	s := &Session{m: m, log: slog.Default(), cur: r, inflight: map[int]int{0: 1}}
	return s, r, lease
}

// stalledAfter runs the watchdog once to arm it, then again after the stall
// timeout has passed, and reports whether the run was marked stalled.
func stalledAfter(s *Session, r *run) bool {
	var w runWatchdog
	w.check(s, r)
	w.at = w.at.Add(-2 * s.m.opts.stallTimeout)
	w.check(s, r)
	return r.stalled
}

func TestBurnPreloadNotStalledWhileInputFlows(t *testing.T) {
	s, r, _ := burnWatchSession(t, true, true, 40*time.Second, 0)
	if stalledAfter(s, r) {
		t.Fatal("text-burn run with no frames was stalled while its input still flows")
	}
}

func TestBurnPreloadStalledWhenInputStops(t *testing.T) {
	s, r, _ := burnWatchSession(t, true, false, 40*time.Second, 0)
	if !stalledAfter(s, r) {
		t.Fatal("text-burn run whose input stopped was not stalled")
	}
}

func TestBurnPreloadStalledAfterCap(t *testing.T) {
	s, r, _ := burnWatchSession(t, true, true, burnPreloadGrace+time.Second, 0)
	if !stalledAfter(s, r) {
		t.Fatal("text-burn run past the grace cap was not stalled")
	}
}

func TestBurnPreloadGraceOnlyBeforeFirstFrame(t *testing.T) {
	s, r, _ := burnWatchSession(t, true, true, 40*time.Second, 5)
	if !stalledAfter(s, r) {
		t.Fatal("run with frames kept the preload grace")
	}
	s, r, _ = burnWatchSession(t, false, true, 40*time.Second, 0)
	if !stalledAfter(s, r) {
		t.Fatal("run without text burn got the preload grace")
	}
}

func TestBurnPreloadHardwareStartupKeepsHW(t *testing.T) {
	for _, tc := range []struct {
		name    string
		burn    bool
		flowing bool
		forced  bool
	}{{"burn flowing", true, true, false}, {"burn stopped", true, false, true}, {"no burn", false, true, true}} {
		t.Run(tc.name, func(t *testing.T) {
			s, r, _ := burnWatchSession(t, tc.burn, tc.flowing, 20*time.Second, 0)
			s.proto = "dash"
			s.m.opts.manifestWait = 10 * time.Second
			s.m.opts.segmentTimeout = 10 * time.Second
			r.hw = true
			r.stalled = false
			var w runWatchdog
			w.check(s, r)
			if s.forceCPU != tc.forced {
				t.Fatalf("forceCPU = %v, want %v", s.forceCPU, tc.forced)
			}
		})
	}
}

// A wedged ffmpeg that stopped reading leaves a source write held: that is not
// a preload, so the stall must still fire.
func TestBurnPreloadStalledOnHeldWriteOnly(t *testing.T) {
	s, r, lease := burnWatchSession(t, true, false, 40*time.Second, 0)
	lease.held.Store(true)
	if !stalledAfter(s, r) {
		t.Fatal("text-burn run with only a held write (reader stopped) was not stalled")
	}
}
