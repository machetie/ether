package debrid

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
)

// A plugin direct stream (Easynews) can need 30-150 s to send the first
// body byte of a cold region. These tests scale that to milliseconds:
// eng.stall (15 s in production) is 100 ms, the plugin first-byte wait
// (180 s) is 1.2 s, and the fake CDN holds the first byte for 300 ms
// (3 x stall) or longer than the wait.

type lockedBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

const (
	fbStall = 100 * time.Millisecond
	fbWait  = 1200 * time.Millisecond
	fbSeek  = 24 * testBlock
)

type fbRig struct {
	*harness
	eng *Engine
	log *lockedBuf
	src core.MediaSource
	rc  readAtContexter
}

// newFBRig opens a source of the given kind: "plugin" is a direct stream
// with Payload.PluginStream, "addon" the same lane without it, "debrid" an
// ordinary debrid link. hedge < 0 turns the hedge/peek path off.
func newFBRig(t *testing.T, kind string, hedge time.Duration) *fbRig {
	t.Helper()
	h := newHarness(t, 64*testBlock, "realdebrid")
	h.cacheEverywhere(testHash)
	cfg := h.svc.Config()
	cfg.ReadAheadChunks = -1 // no speculative requests: counts stay exact
	h.svc.UpdateConfig(cfg)
	lb := &lockedBuf{}
	logger := slog.New(slog.NewTextHandler(lb, &slog.HandlerOptions{Level: slog.LevelDebug}))
	eng := NewEngine(h.svc, EngineOptions{Inner: &fakeInner{}, Cache: newMemCache(), HedgeDelay: hedge, BlockSize: testBlock, Logger: logger})
	t.Cleanup(func() { eng.Close() })
	eng.stall = fbStall
	setFirstByte(eng, fbWait)
	var raw []byte
	if kind == "debrid" {
		rel := torrentRelease("rel-fb")
		var err error
		if raw, err = h.svc.Acquire(context.Background(), rel); err != nil {
			t.Fatal(err)
		}
	} else {
		h.media.mu.Lock()
		h.media.valid["plug"] = true
		h.media.mu.Unlock()
		u := h.media.URL + "/m/plug"
		raw = Payload{Key: "k-fb", ReleaseID: "rel-fb", Kind: KindHTTP, PluginStream: kind == "plugin", Link: u, URL: u,
			Origin: h.media.URL, Path: "Movie.mkv", Size: int64(len(h.media.data))}.Encode()
	}
	src, err := eng.Open(context.Background(), "rel-fb", raw)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { src.Close() })
	return &fbRig{harness: h, eng: eng, log: lb, src: src, rc: src.(readAtContexter)}
}

func (r *fbRig) read(t *testing.T, off int64) ([]byte, error, time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	buf := make([]byte, 4096)
	began := time.Now()
	n, err := r.rc.ReadAtContext(ctx, buf, off)
	return buf[:n], err, time.Since(began)
}

func (r *fbRig) wantBytes(t *testing.T, off int64) time.Duration {
	t.Helper()
	got, err, took := r.read(t, off)
	if err != nil || !bytes.Equal(got, r.media.data[off:off+4096]) {
		t.Fatalf("read at %d: n=%d err=%v\nlog:\n%s", off, len(got), err, r.log.String())
	}
	return took
}

func (r *fbRig) hold(n int32, d time.Duration) {
	r.media.holdFor.Store(int64(d))
	r.media.holdN.Store(n)
}

// a. headers, then a first byte 3 x stall late: the plugin read waits on
// ONE request and never logs an interruption.
func TestPluginFirstByteWaitsOnOneRequest(t *testing.T) {
	r := newFBRig(t, "plugin", -1)
	r.hold(1, 3*fbStall)
	r.wantBytes(t, fbSeek)
	if got := mediaRanges(r.media); len(got) != 1 {
		t.Fatalf("requests = %v, want exactly one", got)
	}
	if strings.Contains(r.log.String(), "body interrupted") {
		t.Fatalf("log has an interruption:\n%s", r.log.String())
	}
	waitNoInflight(t, r.media)
}

// b. The same server and delay on a link that is not a plugin stream
// keeps today's rule: cancelled at the stall limit, retried once. These
// numbers were captured on the unchanged code.
func TestFirstByteDelayNonPluginUnchanged(t *testing.T) {
	for _, kind := range []string{"debrid", "addon"} {
		t.Run(kind, func(t *testing.T) {
			r := newFBRig(t, kind, -1)
			r.hold(1, 3*fbStall)
			r.wantBytes(t, fbSeek)
			if got := mediaRanges(r.media); len(got) != nonPluginRequestsOneHold {
				t.Fatalf("requests = %v, want %d", got, nonPluginRequestsOneHold)
			}
			if !strings.Contains(r.log.String(), "body interrupted") {
				t.Fatalf("expected a body interruption:\n%s", r.log.String())
			}
			waitNoInflight(t, r.media)
		})
		t.Run(kind+"/never", func(t *testing.T) {
			r := newFBRig(t, kind, -1)
			r.hold(100, 5*fbWait)
			_, err, _ := r.read(t, fbSeek)
			if !errors.Is(err, core.ErrSourceUnavailable) {
				t.Fatalf("err = %v, want ErrSourceUnavailable", err)
			}
			if got := mediaRanges(r.media); len(got) != nonPluginRequestsNever {
				t.Fatalf("requests = %d %v, want %d", len(got), got, nonPluginRequestsNever)
			}
			waitNoInflight(t, r.media)
		})
	}
}

// c. After the first byte the normal rule applies: a pause mid-body is cut
// and retried from the incomplete block.
func TestPluginMidBodyPauseStillCutAndRetried(t *testing.T) {
	r := newFBRig(t, "plugin", -1)
	rng := fmt.Sprintf("bytes=%d-%d", fbSeek, fbSeek+freshRunBlocks*testBlock-1)
	r.media.mu.Lock()
	r.media.stallAfter["plug|"+rng] = testBlock + 5
	r.media.mu.Unlock()
	began := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	buf := make([]byte, 2*testBlock)
	if n, err := r.rc.ReadAtContext(ctx, buf, fbSeek); err != nil || n != len(buf) || !bytes.Equal(buf, r.media.data[fbSeek:fbSeek+len(buf)]) {
		t.Fatalf("read n=%d err=%v\n%s", n, err, r.log.String())
	}
	if time.Since(began) > fbWait {
		t.Fatalf("mid-body stall waited the first-byte limit (%v)", time.Since(began))
	}
	if !strings.Contains(r.log.String(), "body interrupted") {
		t.Fatalf("mid-body pause was not retried:\n%s", r.log.String())
	}
	waitNoInflight(t, r.media)
}

// d. A response whose headers never come is not helped by the longer
// first-byte wait: the header wait is the transport's.
func TestPluginHeaderStallUnchanged(t *testing.T) {
	r := newFBRig(t, "plugin", -1)
	r.media.mu.Lock()
	r.media.stall["plug"] = 100 * time.Millisecond // before any header, one request
	r.media.mu.Unlock()
	r.wantBytes(t, fbSeek)
	if got := mediaRanges(r.media); len(got) != 1 {
		t.Fatalf("requests = %v", got)
	}
}

// e. Urgent read with the hedge path on: no duplicate request for a
// plugin stream's late first byte, and one request in all.
func TestPluginFirstByteNoHedgeDuplicate(t *testing.T) {
	r := newFBRig(t, "plugin", 50*time.Millisecond)
	r.hold(1, 3*fbStall)
	r.wantBytes(t, fbSeek)
	if got := mediaRanges(r.media); len(got) != 1 {
		t.Fatalf("requests = %v, want exactly one (no hedge duplicate)", got)
	}
	waitNoInflight(t, r.media)
}

// e2. The same hedged read on a non-plugin direct link still hedges
// (guards the claim that only plugin streams lose the duplicate).
func TestNonPluginFirstByteStillHedges(t *testing.T) {
	r := newFBRig(t, "addon", 50*time.Millisecond)
	r.hold(1, 3*fbStall)
	r.wantBytes(t, fbSeek)
	if got := mediaRanges(r.media); len(got) < 2 {
		t.Fatalf("requests = %v, want a hedge duplicate", got)
	}
}

// f. A first byte that never comes in time is not a dead host: no
// reroute, no link refresh, no 20 s cooldown.
func TestPluginFirstByteTimeoutDoesNotReroute(t *testing.T) {
	for _, hedge := range []time.Duration{-1, 50 * time.Millisecond} {
		t.Run(hedge.String(), func(t *testing.T) {
			r := newFBRig(t, "plugin", hedge)
			r.hold(100, 5*fbWait)
			_, err, _ := r.read(t, fbSeek)
			if !errors.Is(err, core.ErrSourceUnavailable) {
				t.Fatalf("err = %v, want ErrSourceUnavailable", err)
			}
			lg := r.log.String()
			if strings.Contains(lg, "no other route") || strings.Contains(lg, "link refreshed") {
				t.Fatalf("rerouted:\n%s", lg)
			}
			f := r.src.(*httpSource).f
			f.mu.Lock()
			cool := f.rerouteAt
			f.mu.Unlock()
			if !cool.IsZero() {
				t.Fatalf("reroute cooldown set until %v", cool)
			}
			waitNoInflight(t, r.media)
		})
	}
}

// g. A delay beyond the limit ends in ErrSourceUnavailable after about
// one limit (not four), never a hang.
func TestPluginFirstByteBeyondLimitFails(t *testing.T) {
	for _, hedge := range []time.Duration{-1, 50 * time.Millisecond} {
		t.Run(hedge.String(), func(t *testing.T) {
			r := newFBRig(t, "plugin", hedge)
			r.hold(100, 5*fbWait)
			_, err, took := r.read(t, fbSeek)
			if !errors.Is(err, core.ErrSourceUnavailable) {
				t.Fatalf("err = %v, want ErrSourceUnavailable", err)
			}
			if took < fbWait || took > 2*fbWait+fbStall*4 {
				t.Fatalf("failed after %v, want about %v", took, fbWait)
			}
			if got := mediaRanges(r.media); len(got) != 1 {
				t.Fatalf("requests = %v, want one held request", got)
			}
			waitNoInflight(t, r.media)
		})
	}
}

// h. A 206 that ends 35 bytes in (seen live) is a short body: retried on
// a new request, exact bytes, for a plugin stream.
func TestPluginShortBodyIsRetried(t *testing.T) {
	r := newFBRig(t, "plugin", -1)
	r.media.shortN.Store(1)
	r.wantBytes(t, fbSeek)
	if got := mediaRanges(r.media); len(got) != 2 {
		t.Fatalf("requests = %v, want a retry after the short body", got)
	}
	waitNoInflight(t, r.media)
}

// Request counts of today's code for a first byte 3 x stall late (one hold)
// and for one that never comes (every attempt held), captured on the
// unchanged v0.3.31 engine.
const (
	nonPluginRequestsOneHold = 2
	nonPluginRequestsNever   = 4
)
