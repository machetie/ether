package transcode

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/braedonsaunders/ether/internal/config"
	"github.com/braedonsaunders/ether/internal/core"
)

func remuxRequest(t *testing.T, id string, dur time.Duration) core.HLSRequest {
	info := mustParse(t, "mkv_truehd_atmos.json")
	info.Duration = dur
	return core.HLSRequest{
		SessionID: id,
		InputURL:  "http://127.0.0.1:1/source/a",
		Info:      info,
		Decision:  Decide(info, appleTV, allow(), Policy{}),
	}
}

func transcodeRequest(t *testing.T, id string) core.HLSRequest {
	info := mustParse(t, "mkv_hevc_hdr10.json")
	info.Duration = 10 * time.Minute
	return core.HLSRequest{
		SessionID: id,
		InputURL:  "http://127.0.0.1:1/source/t",
		Info:      info,
		Decision:  Decide(info, plexWeb, allow(), Policy{}),
	}
}

func get(t *testing.T, s core.HLSSession, n int) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/seg/%d", n), nil)
	s.ServeSegment(rec, mediaRequest(s, req, n), n)
	return rec
}

func startSession(t *testing.T, m *Manager, req core.HLSRequest) *Session {
	t.Helper()
	hs, err := m.StartHLS(context.Background(), req)
	if err != nil {
		t.Fatalf("StartHLS: %v", err)
	}
	return hs.(*Session)
}

func TestPrimeOpeningStartsAtAdmittedSegment(t *testing.T) {
	fr := newFakeRunner()
	m := newTestManager(t, fr, config.Transcode{})
	req := transcodeRequest(t, "prime-opening")
	req.LazyStart = true
	req.StartOffset = 3 * time.Minute
	s := startSession(t, m, req)
	if got := fr.startCount(); got != 0 {
		t.Fatalf("lazy setup started %d encoders", got)
	}
	s.PrimeOpening()
	s.PrimeOpening()
	if got := fr.startCount(); got != 1 {
		t.Fatalf("opening prime started %d encoders, want one", got)
	}
	if got := strings.Join(fr.lastStart(), " "); !strings.Contains(got, "-ss 180.000") {
		t.Fatalf("encoder did not start at the admitted offset: %s", got)
	}
	if r := get(t, s, 0); r.Code != http.StatusOK || fr.startCount() != 1 {
		t.Fatalf("opening GET status = %d, encoder starts = %d", r.Code, fr.startCount())
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	// Generous: real ffmpeg work on a busy, race-instrumented CI runner can
	// take several seconds; a condition that holds returns at once.
	deadline := time.Now().Add(time.Minute)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestSessionServesPlaylistAndSegments(t *testing.T) {
	fr := newFakeRunner()
	m := newTestManager(t, fr, config.Transcode{})
	s := startSession(t, m, remuxRequest(t, "abc", 10*time.Minute))

	rec := httptest.NewRecorder()
	s.ServePlaylist(rec, httptest.NewRequest(http.MethodGet, "/index.m3u8", nil))
	body := rec.Body.String()
	if rec.Header().Get("Content-Type") != "application/vnd.apple.mpegurl" {
		t.Errorf("content type %q", rec.Header().Get("Content-Type"))
	}
	if n := strings.Count(body, "#EXTINF"); n != 150 {
		t.Errorf("segments in playlist = %d, want 150", n)
	}
	if !strings.Contains(body, "00149.ts") || !strings.Contains(body, "#EXT-X-PLAYLIST-TYPE:VOD") {
		t.Errorf("playlist:\n%s", body[:200])
	}

	r := get(t, s, 0)
	if r.Code != 200 || !strings.HasPrefix(segText(r.Body.Bytes()), "segment 0") {
		t.Fatalf("segment 0: %d %q", r.Code, r.Body.String())
	}
	if ct := r.Header().Get("Content-Type"); ct != "video/mp2t" {
		t.Errorf("segment content type %q", ct)
	}
	if r := get(t, s, 2); r.Code != 200 || !strings.HasPrefix(segText(r.Body.Bytes()), "segment 2") {
		t.Fatalf("segment 2: %d %q", r.Code, r.Body.String())
	}
	if fr.startCount() != 1 {
		t.Errorf("ffmpeg starts = %d, want 1", fr.startCount())
	}
	first := fr.lastStart()
	if argValue(first, "-start_number") != "0" || hasArg(first, "-ss") {
		t.Errorf("first run args: %v", first)
	}
	if r := get(t, s, 150); r.Code != 404 {
		t.Errorf("past end: %d", r.Code)
	}
	if r := get(t, s, -5); r.Code != 404 {
		t.Errorf("negative: %d", r.Code)
	}
	if _, ok := m.Session("abc"); !ok {
		t.Error("Session lookup failed")
	}
	if p := s.Progress(); p.Speed != 4 {
		t.Errorf("progress %+v", p)
	}
}

func TestSessionStartupSegmentsWaitsForLeadingBuffer(t *testing.T) {
	info := mustParse(t, "mkv_truehd_atmos.json")
	info.Duration = 10 * time.Minute
	decisions := map[string]core.Decision{
		"copy": {
			Kind: core.DecisionRemux, VideoCopy: true, AudioCopy: true,
			Container: ContainerMPEGTS, AudioStream: 1, SubtitleStream: -1,
		},
		"copy-video-transcode-audio": {
			Kind: core.DecisionRemux, VideoCopy: true, AudioCopy: false,
			AudioCodec: "eac3", AudioChannels: 6, AudioBitrateKbps: 640,
			Container: ContainerMPEGTS, AudioStream: 1, SubtitleStream: -1,
		},
		"full-transcode": {
			Kind: core.DecisionTranscode, VideoCodec: "h264", AudioCodec: "eac3",
			MaxHeight: 1080, BitrateKbps: 8000, AudioChannels: 6, AudioBitrateKbps: 640,
			Container: ContainerMPEGTS, AudioStream: 1, SubtitleStream: -1,
		},
	}
	for name, decision := range decisions {
		t.Run(name, func(t *testing.T) {
			fr := newFakeRunner()
			gate := make(chan struct{})
			fr.segGate = gate
			m := newTestManager(t, fr, config.Transcode{})
			s := startSession(t, m, core.HLSRequest{
				SessionID: "startup-buffer-" + name, InputURL: "http://slow/source.mkv",
				Info: info, Decision: decision, StartupSegments: 4,
			})

			done := make(chan *httptest.ResponseRecorder, 1)
			go func() { done <- get(t, s, 0) }()
			// Three pieces are one too few for four segments.
			for range 3 {
				gate <- struct{}{}
			}
			waitFor(t, "first segment", func() bool {
				_, last := fr.lastProc().isParked()
				s.mu.Lock()
				defer s.mu.Unlock()
				return last == 2 && s.segmentPublishedLocked(0, 0)
			})
			select {
			case <-done:
				t.Fatal("first segment was served before the four-segment startup buffer was ready")
			case <-time.After(100 * time.Millisecond): // a right server never comes, however long
			}
			close(gate)
			select {
			case rec := <-done:
				if rec.Code != http.StatusOK || !strings.HasPrefix(segText(rec.Body.Bytes()), "segment 0") {
					t.Fatalf("segment 0: %d %q", rec.Code, rec.Body.String())
				}
			case <-time.After(time.Minute):
				t.Fatal("first segment did not finish after the startup buffer became ready")
			}
		})
	}
}

func TestRokuStartupBufferFollowsAdaptiveAudioTranscodeRendition(t *testing.T) {
	fr := newFakeRunner()
	fr.segDelay = 150 * time.Millisecond
	m := newTestManager(t, fr, config.Transcode{ABRLadder: true, ABRLadderUnderCopy: true}, withRungDwell(8*time.Second))
	info := mustParse(t, "mkv_truehd_atmos.json")
	info.Duration = 10 * time.Minute
	req := core.HLSRequest{
		SessionID: "roku-audio-transcode", InputURL: "http://slow/top-gun.mkv", Info: info,
		StartupSegments: 4,
		Decision: core.Decision{
			Kind: core.DecisionRemux, VideoCopy: true, AudioCopy: false,
			AudioCodec: "eac3", AudioChannels: 6, AudioBitrateKbps: 640,
			Container: ContainerMPEGTS, AudioStream: 1, SubtitleStream: -1,
		},
	}
	s := startSession(t, m, req)
	if rec := get(t, s, 0); rec.Code != http.StatusOK {
		t.Fatalf("initial rendition segment 0: %d %q", rec.Code, rec.Body.String())
	}
	var low core.HLSRung
	for _, rung := range s.Rungs() {
		if rung.ID == "360p800k" {
			low = rung
			break
		}
	}
	if low.ID == "" {
		t.Fatalf("missing Roku-selected 360p rendition: %+v", s.Rungs())
	}
	track := s.rungTrack(low.ID)
	gate := make(chan struct{})
	fr.mu.Lock()
	fr.segGate = gate // for the run of this rendition
	fr.mu.Unlock()
	done := make(chan *httptest.ResponseRecorder, 1)
	started := time.Now()
	go func() {
		rec := httptest.NewRecorder()
		req := mediaRequest(s, httptest.NewRequest(http.MethodGet, "/360p800k/00000.ts", nil), 0)
		s.ServeRungSegment(rec, req, low.ID, 0)
		done <- rec
	}()
	gate <- struct{}{}
	waitFor(t, "selected rendition first segment", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.segmentPublishedLocked(track, 0)
	})
	if time.Since(started) >= 7*time.Second {
		t.Fatal("selected startup rendition waited for the normal eight-second rung dwell")
	}
	s.mu.Lock()
	fourthReady := s.segmentPublishedLocked(track, 3)
	s.mu.Unlock()
	if fourthReady {
		t.Fatal("slow-source test did not observe the selected rendition before its startup lead completed")
	}
	select {
	case <-done:
		t.Fatal("selected rendition segment 0 was served before its own four-segment lead was ready")
	default:
	}
	for range 3 {
		gate <- struct{}{}
	}
	select {
	case rec := <-done:
		if rec.Code != http.StatusOK || !strings.HasPrefix(segText(rec.Body.Bytes()), "segment 0") {
			t.Fatalf("selected rendition segment 0: %d %q", rec.Code, rec.Body.String())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("selected rendition did not finish after its startup lead became ready")
	}
}

func TestRokuStartupBufferStartsAtResumeSegment(t *testing.T) {
	s := &Session{
		startupSegments: 4,
		startupSegment:  39,
		dir:             t.TempDir(),
		container:       ContainerMPEGTS,
		total:           41,
		sessionDelivery: sessionDelivery{done: []map[int]bool{{39: true}}},
	}
	if missing := s.startupBufferDependencyLocked(0, 39); missing != 40 {
		t.Fatalf("resume start dependency = %d, want 40", missing)
	}
	if err := os.WriteFile(s.trackSegPath(0, 40), []byte("segment"), 0o600); err != nil {
		t.Fatal(err)
	}
	s.done[0][40] = true
	if missing := s.startupBufferDependencyLocked(0, 39); missing != -1 {
		t.Fatalf("resume start dependency = %d, want none", missing)
	}
}

func TestSpikeGovernorReplansUpcomingCopySegment(t *testing.T) {
	segDur := 4 * time.Second
	plan := buildTimeline(time.Minute, segDur, timelineOptions{steadyMode: ModeCopy})
	s := &Session{
		m:         &Manager{opts: options{maxAhead: 20 * time.Second}},
		id:        "governor-test",
		dir:       t.TempDir(),
		segDur:    segDur,
		container: ContainerMPEGTS,
		log:       slog.Default(),
		sessionEncoding: sessionEncoding{
			cur: &run{track: 0, mode: ModeCopy, planEnd: -1, maxDone: 1},
		},
		sessionDelivery: sessionDelivery{
			lastReq: 0,
			done:    []map[int]bool{{1: true}},
		},
		sessionAdaptation: sessionAdaptation{
			plan:       plan,
			adapt:      adaptiveSettings{Governor: true, SpikeMargin: 1.25},
			governorOn: true,
			segSizes:   map[int]int64{1: 2_000_000},
		},
	}
	s.goodput.add(250_000, time.Second)
	s.goodput.add(250_000, time.Second)
	s.maybeGovernLocked()
	if got := plan.ClampKbps(1); got != 1600 {
		t.Fatalf("clamp = %d kbps, want 1600", got)
	}
	if s.cur.planEnd != 1 {
		t.Fatalf("copy run boundary = %d, want 1", s.cur.planEnd)
	}
	if s.done[0][1] {
		t.Fatal("stale copy segment remained eligible after clamp planning")
	}
}

func TestSpikeGovernorCopySessionServesVODWithEndlist(t *testing.T) {
	fr := newFakeRunner()
	m := newTestManager(t, fr, config.Transcode{SpikeGovernor: true})
	cases := []struct {
		name      string
		container string
		wantGov   bool
	}{
		{name: "mpegts", container: ContainerMPEGTS, wantGov: true},
		{name: "mkv", container: ContainerMatroska, wantGov: false},
		{name: "fmp4", container: ContainerFMP4, wantGov: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := remuxRequest(t, "gov-"+tc.name, 10*time.Minute)
			req.Decision.VideoCopy = true
			req.Decision.Container = tc.container
			if tc.container == ContainerMatroska {
				req.Info.Keyframes = everyKeyframe(req.Info.Duration, DefaultSegmentDuration)
			}
			s := startSession(t, m, req)
			if s.governorOn != tc.wantGov {
				t.Fatalf("governorOn = %v, want %v", s.governorOn, tc.wantGov)
			}
			rec := httptest.NewRecorder()
			s.ServePlaylist(rec, httptest.NewRequest(http.MethodGet, "/index.m3u8", nil))
			body := rec.Body.String()
			if !strings.Contains(body, "#EXT-X-PLAYLIST-TYPE:VOD\n") {
				t.Fatalf("missing VOD playlist type:\n%s", body[:min(len(body), 300)])
			}
			if strings.Contains(body, "#EXT-X-PLAYLIST-TYPE:EVENT") {
				t.Fatalf("unexpected EVENT playlist type:\n%s", body[:min(len(body), 300)])
			}
			if !strings.Contains(body, "#EXT-X-ENDLIST\n") {
				t.Fatalf("missing EXT-X-ENDLIST in initial playlist")
			}
		})
	}
}

func TestSessionSeekRestarts(t *testing.T) {
	fr := newFakeRunner()
	fr.segDelay = 30 * time.Millisecond
	m := newTestManager(t, fr, config.Transcode{})
	s := startSession(t, m, remuxRequest(t, "seek", time.Hour))
	firstProc := fr.lastProc()

	// Far ahead: restart at 100 with -ss 400.
	if r := get(t, s, 100); r.Code != 200 || !strings.Contains(r.Body.String(), "segment 100 args-ss=400.000") {
		t.Fatalf("segment 100: %d %q", r.Code, r.Body.String())
	}
	if fr.startCount() != 2 {
		t.Fatalf("starts = %d, want 2", fr.startCount())
	}
	if !firstProc.wasKilled() {
		t.Error("old ffmpeg not killed on seek")
	}
	last := fr.lastStart()
	if argValue(last, "-ss") != "400.000" {
		t.Errorf("restart args: %v", last)
	}
	// Just ahead of the encoder: wait, no restart.
	if r := get(t, s, 103); r.Code != 200 {
		t.Fatalf("segment 103: %d", r.Code)
	}
	if fr.startCount() != 2 {
		t.Errorf("near-ahead request restarted ffmpeg (%d starts)", fr.startCount())
	}
	// Behind the run's start and not on disk: restart there.
	if r := get(t, s, 40); r.Code != 200 || !strings.Contains(r.Body.String(), "segment 40 args-ss=160.000") {
		t.Fatalf("segment 40: %d %q", r.Code, r.Body.String())
	}
	if fr.startCount() != 3 {
		t.Errorf("starts = %d, want 3", fr.startCount())
	}
	// Segments produced by an earlier run are served from disk.
	if r := get(t, s, 101); r.Code != 200 || !strings.Contains(r.Body.String(), "segment 101") {
		t.Fatalf("segment 101: %d", r.Code)
	}
	if fr.startCount() != 3 {
		t.Errorf("finished segment caused a restart (%d starts)", fr.startCount())
	}
}

func TestIndexedAndroidMatroskaRestartsForShortForwardSeek(t *testing.T) {
	m := newTestManager(t, newFakeRunner(), config.Transcode{})
	s := &Session{
		m: m, container: ContainerMatroska, androidMatroskaHLS: true,
		segDur: 2 * time.Second, plan: &Timeline{steady: 2 * time.Second, keyframed: true},
		cur:      &run{produced: 15, maxDone: 14, spec: runSpec{Decision: core.Decision{VideoCopy: true}}},
		inflight: map[int]int{16: 1, 23: 1},
		done:     []map[int]bool{{14: true}},
		lastReq:  14,
	}
	if s.needsRestartLocked(23) {
		t.Fatal("a forward request displaced an older GET that was still waiting")
	}
	delete(s.inflight, 16)
	s.inflight[14] = 1 // The client may still be reading a published segment.
	if !s.needsRestartLocked(23) || !s.mayMoveEncoderLocked(0, 23, true) {
		t.Fatal("the 16-second hop should restart at the indexed GOP")
	}
	s.inflight[16] = 1
	if s.needsRestartLocked(16) {
		t.Fatal("a contiguous buffer fill should keep the producer")
	}
	s.androidMatroskaHLS = false
	if s.needsRestartLocked(23) {
		t.Fatal("other transports should retain the regular restart window")
	}
}

func TestSessionStartOffset(t *testing.T) {
	fr := newFakeRunner()
	m := newTestManager(t, fr, config.Transcode{})
	req := remuxRequest(t, "off", 10*time.Minute)
	req.StartOffset = 5 * time.Minute
	req.SegmentDuration = 6 * time.Second
	s := startSession(t, m, req)
	if r := get(t, s, 0); r.Code != 200 || !strings.Contains(r.Body.String(), "args-ss=300.000") {
		t.Fatalf("segment 0: %d %q", r.Code, r.Body.String())
	}
	rec := httptest.NewRecorder()
	s.ServePlaylist(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if n := strings.Count(rec.Body.String(), "#EXTINF:6.000000"); n != 50 {
		t.Errorf("segments = %d, want 50", n)
	}
	// A copy without a keyframe index is cut at every keyframe and
	// regrouped onto the playlist.
	if argValue(fr.lastStart(), "-hls_time") != "0.500" || argValue(fr.lastStart(), "-start_number") != "0" {
		t.Errorf("chunked copy args %v", fr.lastStart())
	}
}

func TestSessionHardwareFallsBackToCPU(t *testing.T) {
	fr := newFakeRunner()
	fr.failStart = func(args []string) (string, bool) {
		if argValue(args, "-c:v") == "h264_videotoolbox" {
			return "[h264_videotoolbox @ 0x1] Error: cannot create compression session: -12902", true
		}
		return "", false
	}
	m := newTestManager(t, fr, config.Transcode{HWAccel: "auto"})
	if m.HWAccel().Name != AccelVideoToolbox {
		t.Fatalf("hw = %+v", m.HWAccel())
	}
	s := startSession(t, m, transcodeRequest(t, "hw"))
	if r := get(t, s, 0); r.Code != 200 {
		t.Fatalf("segment 0: %d %s", r.Code, r.Body.String())
	}
	if fr.startCount() != 2 {
		fr.mu.Lock()
		for i, args := range fr.starts {
			t.Logf("start %d c:v=%s graph=%s", i, argValue(args, "-c:v"), argValue(args, "-filter_complex"))
		}
		fr.mu.Unlock()
		t.Errorf("starts = %d, want 2 (hw then cpu)", fr.startCount())
	}
	if enc := argValue(fr.lastStart(), "-c:v"); enc != "libx264" {
		t.Errorf("fallback encoder %q", enc)
	}
	if s.HWAccelerated() {
		t.Error("session still reports hardware")
	}
	// Later restarts stay on CPU.
	get(t, s, 100)
	if enc := argValue(fr.lastStart(), "-c:v"); enc != "libx264" {
		t.Errorf("after seek encoder %q", enc)
	}
}

func TestSessionMissingFilterTriesNextGraph(t *testing.T) {
	fr := newFakeRunner()
	fr.failStart = func(args []string) (string, bool) {
		if strings.Contains(argValue(args, "-filter_complex"), "zscale") {
			return "No such filter: 'zscale'", true
		}
		return "", false
	}
	failures := make(chan error, 2)
	m := newTestManager(t, fr, config.Transcode{HWAccel: "none"}, WithFailureHandler(func(_ string, _ time.Duration, err error) {
		failures <- err
	}))
	info := core.MediaInfo{Duration: time.Minute, Container: "mkv", Streams: []core.StreamInfo{
		{Index: 0, Type: "video", Codec: "h264", Width: 720, Height: 480, BitDepth: 8},
		{Index: 1, Type: "audio", Codec: "aac", Channels: 2},
	}}
	caps := appleTV
	caps.HLSContainers = []string{"mkv"}
	opts := allow()
	opts.DirectPlay, opts.DirectStream = false, false
	d := Decide(info, caps, opts, Policy{})
	s := startSession(t, m, core.HLSRequest{SessionID: "bt601", InputURL: "http://127.0.0.1:1/dvd", Info: info, Decision: d})
	if r := get(t, s, 0); r.Code != 200 {
		t.Fatalf("segment 0: %d %s", r.Code, r.Body.String())
	}
	if fr.startCount() != 2 {
		t.Fatalf("starts = %d, want zscale then colorspace", fr.startCount())
	}
	graphs := []string{}
	fr.mu.Lock()
	for _, args := range fr.starts {
		graphs = append(graphs, argValue(args, "-filter_complex"))
	}
	fr.mu.Unlock()
	if !strings.Contains(graphs[0], "zscale") || strings.Contains(graphs[1], "zscale") || !strings.Contains(graphs[1], "colorspace=") {
		t.Fatalf("graphs %q", graphs)
	}
}

// While a replacement encoder is being launched, a fetch at that position
// must wait for it; a seek to a different position must still supersede it.
func TestPendingEncoderStartCoalescesSamePosition(t *testing.T) {
	s := &Session{}
	s.pendingStart, s.pendingSegment, s.pendingTrack = true, 7, 0
	if s.needsRestartLocked(7) {
		t.Fatal("same-position fetch would replace the pending encoder")
	}
	if !s.needsRestartLocked(8) {
		t.Fatal("newer seek must supersede the pending encoder")
	}
	s.wantTrack = 1
	if !s.needsRestartLocked(7) {
		t.Fatal("a different rendition must not reuse the pending encoder")
	}
}

func TestSessionMissingToneMapFilterDoesNotRetrySameGraph(t *testing.T) {
	fr := newFakeRunner()
	fr.failStart = func(args []string) (string, bool) {
		return "No such filter: 'zscale'", true
	}
	failures := make(chan error, 2)
	m := newTestManager(t, fr, config.Transcode{HWAccel: "none"}, WithFailureHandler(func(_ string, _ time.Duration, err error) {
		failures <- err
	}))
	// Strip every tone-map alternative so the retry has no second graph.
	m.editTestState(func(st *hardwareState) {
		st.feat.filters = map[string]bool{}
		for name := range testFeatures().filters {
			st.feat.filters[name] = true
		}
		for _, name := range []string{"libplacebo", "tonemap_opencl", "scale_vt", "tonemap_vaapi", "tonemap_cuda", "tonemap_videotoolbox", "colorspace"} {
			delete(st.feat.filters, name)
		}
	})
	s := startSession(t, m, transcodeRequest(t, "hdr-noz"))
	r := get(t, s, 0)
	if r.Code != http.StatusBadGateway && r.Code != http.StatusInternalServerError {
		t.Fatalf("code %d %s", r.Code, r.Body.String())
	}
	if fr.startCount() != 1 {
		t.Fatalf("starts = %d, want one zscale attempt and no identical retry", fr.startCount())
	}
	select {
	case err := <-failures:
		if err == nil || !strings.Contains(err.Error(), "tone-map") || strings.Contains(err.Error(), "No such filter") {
			t.Fatalf("handler err %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("failure handler not called")
	}
	if !strings.Contains(m.Capability().PlaybackError, "tone-map") {
		t.Fatalf("capability %+v", m.Capability())
	}
}

func TestSessionInputFailure(t *testing.T) {
	fr := newFakeRunner()
	fr.failStart = func([]string) (string, bool) { return "http://x: Server returned 404 Not Found", true }
	failures := make(chan time.Duration, 4)
	m := newTestManager(t, fr, config.Transcode{}, WithFailureHandler(func(id string, at time.Duration, err error) {
		failures <- at
	}))
	s := startSession(t, m, remuxRequest(t, "bad", time.Hour))
	r := get(t, s, 0)
	if r.Code != http.StatusBadGateway {
		t.Fatalf("code %d", r.Code)
	}
	// The retry used a larger probe.
	sawBig := false
	fr.mu.Lock()
	for _, a := range fr.starts {
		if argValue(a, "-probesize") == "50000000" {
			sawBig = true
		}
	}
	fr.mu.Unlock()
	if !sawBig {
		t.Error("no retry with a larger probesize")
	}
	select {
	case <-failures:
	case <-time.After(10 * time.Second):
		t.Error("failure handler not called")
	}
	if s.StartupOutputFailed() {
		t.Fatal("source-read failure classified as an encoder startup failure")
	}
}

func TestEncoderOpenFailureSurvivesPlaybackStartFailure(t *testing.T) {
	fr := newFakeRunner()
	fr.failStart = func([]string) (string, bool) {
		return "[libx264] Error while opening encoder", true
	}
	failures := make(chan error, 1)
	m := newTestManager(t, fr, config.Transcode{}, WithInputFailureHandler(func(_, _ string, _ time.Duration, err error) {
		failures <- err
	}))
	s := startSession(t, m, transcodeRequest(t, "failed-encoder-open"))
	if r := get(t, s, 0); r.Code != http.StatusBadGateway {
		t.Fatalf("encoder open response: %d %s", r.Code, r.Body.String())
	}
	select {
	case err := <-failures:
		if !errors.Is(err, ErrStartupOutput) {
			t.Fatalf("failure callback lost output classification: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("failure handler not called")
	}
	s.FailPlaybackStart()
	if !s.StartupOutputFailed() {
		t.Fatal("terminal playback failure erased the encoder classification")
	}
}

func TestDiskFullAtEncoderOpenDoesNotTriggerStartupRecovery(t *testing.T) {
	const stderr = "Could not write header for output file #0: No space left on device"
	fr := newFakeRunner()
	fr.failStart = func([]string) (string, bool) { return stderr, true }
	failures := make(chan error, 1)
	m := newTestManager(t, fr, config.Transcode{}, WithInputFailureHandler(func(_, _ string, _ time.Duration, err error) {
		failures <- err
	}))
	s := startSession(t, m, transcodeRequest(t, "full-output-disk"))
	if r := get(t, s, 0); r.Code != http.StatusBadGateway {
		t.Fatalf("disk-full response: %d %s", r.Code, r.Body.String())
	}
	if encoderStartupOutputError(stderr) || s.StartupOutputFailed() {
		t.Fatal("server write failure classified as an encoder startup failure")
	}
	if starts := fr.startCount(); starts != 1 {
		t.Fatalf("started %d encoders after a server write failure, want 1", starts)
	}
	select {
	case err := <-failures:
		t.Fatalf("server write failure triggered a failover: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestPlaybackStartupFailureReturnsBadGateway(t *testing.T) {
	m := newTestManager(t, newFakeRunner(), config.Transcode{})
	s := startSession(t, m, remuxRequest(t, "startup-failed", time.Hour))
	s.FailPlaybackStart()
	r := get(t, s, 0)
	if r.Code != http.StatusBadGateway || strings.TrimSpace(r.Body.String()) != errPlaybackStart.Error() {
		t.Fatalf("segment response = %d %q", r.Code, r.Body.String())
	}
}

func TestSessionMidStreamFailureReported(t *testing.T) {
	fr := newFakeRunner()
	fr.failAfter = 3
	got := make(chan time.Duration, 4)
	m := newTestManager(t, fr, config.Transcode{}, WithFailureHandler(func(id string, at time.Duration, err error) {
		if id == "mid" && err != nil {
			got <- at
		}
	}))
	startSession(t, m, remuxRequest(t, "mid", time.Hour))
	select {
	case at := <-got:
		if at != 12*time.Second {
			t.Errorf("failure at %v, want 12s", at)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("failure handler not called")
	}
}

// HLS with fMP4 fails the same way as DASH past the end of a shorter copy.
func TestHLSShorterReplacementEndsTitle(t *testing.T) {
	fr := newFakeRunner()
	fr.failStart = func(args []string) (string, bool) {
		at, _ := strconv.ParseFloat(argValue(args, "-ss"), 64)
		return "No filtered frames for output stream, trying to initialize anyway.\n[mp4 @ 0x1] Cannot write moov atom before EAC3 packets parsed.",
			strings.HasSuffix(argValue(args, "-i"), "/b") && at >= 260
	}
	m := newTestManager(t, fr, config.Transcode{HWAccel: "auto"})
	req := transcodeRequest(t, "hls-short")
	req.Decision.Container = ContainerFMP4
	req.Info.Duration = 400 * time.Second
	s := startSession(t, m, req)
	if r := get(t, s, 0); r.Code != http.StatusOK {
		t.Fatalf("segment 0: %d", r.Code)
	}
	short := req.Info
	short.Duration = 260 * time.Second
	if err := s.SwapInput(t.Context(), "http://127.0.0.1:1/source/b", short, 10*time.Second); err != nil {
		t.Fatal(err)
	}
	past := 0
	for s.segStart(past) < short.Duration {
		past++
	}
	if r := get(t, s, past+1); r.Code != http.StatusNotFound {
		t.Errorf("segment past the end: %d", r.Code)
	}
	if !m.workingHardwareEncoder() {
		t.Error("the end of the source paused the graphics card for every session")
	}
	fr.mu.Lock()
	defer fr.mu.Unlock()
	for _, args := range fr.starts {
		if argValue(args, "-c:v") == "libx264" {
			t.Fatal("the end of the source moved the session to the processor")
		}
	}
}

func TestEmptyInputIsNotAnEncoderFailure(t *testing.T) {
	const empty = "[vo0->#0:0 @ 0x1] No filtered frames for output stream, trying to initialize anyway.\n[mp4 @ 0x1] Cannot write moov atom before EAC3 packets parsed."
	spec := runSpec{Accel: core.HWAccel{Name: AccelQSV}, Decision: core.Decision{VideoCodec: "h264"}}
	if looksLikeEncoderFailure(empty, spec) {
		t.Error("an input without packets counted as an encoder failure")
	}
	if !looksLikeEncoderFailure(empty+"\n[h264_qsv @ 0x1] Error initializing the encoder", spec) {
		t.Error("a real encoder failure was missed")
	}
}

func TestSessionSwapInput(t *testing.T) {
	fr := newFakeRunner()
	fr.segDelay = 10 * time.Millisecond
	m := newTestManager(t, fr, config.Transcode{})
	req := remuxRequest(t, "swap", time.Hour)
	s := startSession(t, m, req)
	if r := get(t, s, 0); r.Code != 200 {
		t.Fatal(r.Code)
	}
	// The new release has DTS instead of TrueHD+AC3, same language.
	newInfo := mustParse(t, "mkv_truehd_atmos.json")
	newInfo.Duration = time.Hour
	newInfo.Streams = []core.StreamInfo{newInfo.Streams[0], newInfo.Streams[3]}
	newInfo.Streams[1].Language = "eng"
	if err := s.SwapInput(context.Background(), "http://127.0.0.1:1/source/b", newInfo, 41*time.Second); err != nil {
		t.Fatal(err)
	}
	last := fr.lastStart()
	if argValue(last, "-i") != "http://127.0.0.1:1/source/b" || argValue(last, "-ss") != "40.000" {
		t.Errorf("swap args: %v", last)
	}
	r := get(t, s, 10)
	if r.Code != 200 || !strings.Contains(r.Body.String(), "input=http://127.0.0.1:1/source/b") {
		t.Fatalf("segment 10 after swap: %d %q", r.Code, r.Body.String())
	}
	d := s.Decision()
	if d.AudioStream != 3 || d.AudioCopy || d.AudioCodec != "eac3" || !d.VideoCopy {
		t.Errorf("adapted decision %+v", d)
	}
	if err := s.SwapInput(context.Background(), "", newInfo, 0); err == nil {
		t.Error("empty URL accepted")
	}
}

func TestAdaptDecisionReencodesChangedVideo(t *testing.T) {
	old := mustParse(t, "mkv_truehd_atmos.json") // h264
	hevc := mustParse(t, "mkv_hevc_hdr10.json")  // hevc HDR10
	d := Decide(old, appleTV, allow(), Policy{})
	nd := adaptDecision(d, old, hevc, ContainerMPEGTS)
	if nd.VideoCopy || nd.Kind != core.DecisionTranscode || nd.VideoCodec != "h264" || nd.MaxHeight != 1080 || !nd.ToneMap {
		t.Errorf("adapted %+v", nd)
	}
	if nd.Container != ContainerMPEGTS || !strings.Contains(nd.Reason, "failover") {
		t.Errorf("adapted %+v", nd)
	}
}

func TestSessionEndOfInput(t *testing.T) {
	fr := newFakeRunner()
	fr.lastSeg = 3 // the file is shorter than its reported duration
	m := newTestManager(t, fr, config.Transcode{})
	s := startSession(t, m, remuxRequest(t, "eof", time.Minute))
	if r := get(t, s, 3); r.Code != 200 {
		t.Fatalf("segment 3: %d", r.Code)
	}
	waitFor(t, "run to finish", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.endSeg == 3
	})
	if r := get(t, s, 5); r.Code != 404 && r.Code != http.StatusBadGateway {
		t.Errorf("past EOF: %d", r.Code)
	}
}

// A remux that EOFs after one buffered window (lab: Lupin DoVi-p8 resume
// at 41:20, run 620–692 of 730, then 44× 404 on 693) must start the next
// run for the sequential segment, never 404 it.
func TestRemuxRestartsAfterPrematureEOF(t *testing.T) {
	fr := newFakeRunner()
	fr.eofAfter = 25
	fr.segDelay = time.Millisecond
	m := newTestManager(t, fr, config.Transcode{}, WithBuffering(24*time.Second, 2*time.Minute, 3*time.Minute))
	s := startSession(t, m, remuxRequest(t, "premature-eof", 48*time.Minute+39*time.Second))
	resume := 620
	if r := get(t, s, resume); r.Code != 200 {
		t.Fatalf("resume segment %d: %d %s", resume, r.Code, r.Body.String())
	}
	startsAfterResume := fr.startCount()
	next := resume + fr.eofAfter
	waitFor(t, "resume window to end", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.done[0][next] {
			return true
		}
		if s.cur != nil && s.cur.startSeg >= next {
			return true
		}
		return s.resumeAt >= next && s.cur == nil
	})
	s.mu.Lock()
	ended := s.endSeg
	s.mu.Unlock()
	if ended >= 0 && ended < s.total-1 {
		t.Fatalf("endSeg=%d declared the title over at a window boundary (total=%d)", ended, s.total)
	}
	if r := get(t, s, next); r.Code != 200 {
		t.Fatalf("segment %d after window EOF: %d %s (want 200, not 404)", next, r.Code, r.Body.String())
	}
	if fr.startCount() <= startsAfterResume && !func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.done[0][next]
	}() {
		t.Fatalf("encoder did not continue after the window ended: starts=%d", fr.startCount())
	}
}

// A remux restart whose -ss lands on the previous GOP (lab: DoVi p8 at
// 695, ffmpeg finished lastSegment=694 with maxDone=-1) must alias that
// boundary and start the next segment, never loop 143 times into 502s.
func TestRemuxEmptyRestartAdvances(t *testing.T) {
	fr := newFakeRunner()
	fr.eofAfter = 25
	fr.emptyOnceFrom = 640
	fr.segDelay = time.Millisecond
	m := newTestManager(t, fr, config.Transcode{}, WithBuffering(24*time.Second, 2*time.Minute, 3*time.Minute))
	s := startSession(t, m, remuxRequest(t, "empty-restart", 48*time.Minute+39*time.Second))
	if r := get(t, s, 620); r.Code != 200 {
		t.Fatalf("resume 620: %d %s", r.Code, r.Body.String())
	}
	startsAfterResume := fr.startCount()
	waitFor(t, "empty restart at the window boundary", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.emptyAt >= 640
	})
	s.mu.Lock()
	hole := s.emptyAt
	s.mu.Unlock()
	if r := get(t, s, hole); r.Code != 200 {
		t.Fatalf("boundary %d after empty restart: %d %s", hole, r.Code, r.Body.String())
	}
	if r := get(t, s, hole+1); r.Code != 200 {
		t.Fatalf("advanced %d: %d %s", hole+1, r.Code, r.Body.String())
	}
	if n := fr.startCount() - startsAfterResume; n > 6 {
		t.Fatalf("empty restart looped: %d extra starts (want a handful, not 143)", n)
	}
	fr.mu.Lock()
	started := append([][]string(nil), fr.starts[startsAfterResume:]...)
	fr.mu.Unlock()
	advanced := false
	for _, args := range started {
		ss, _ := strconv.ParseFloat(argValue(args, "-ss"), 64)
		if int(ss/4) > hole {
			advanced = true
			break
		}
	}
	if !advanced {
		t.Fatalf("encoder did not advance past the empty %d restart", hole)
	}
}

func TestSessionFMP4Init(t *testing.T) {
	fr := newFakeRunner()
	m := newTestManager(t, fr, config.Transcode{})
	info := mustParse(t, "mkv_hevc_hdr10.json")
	info.Duration = time.Minute
	s := startSession(t, m, core.HLSRequest{SessionID: "f", InputURL: "http://h/x", Info: info, Decision: Decide(info, iOS, allow(), Policy{})})
	if s.Container() != ContainerFMP4 {
		t.Fatalf("container %s", s.Container())
	}
	r := get(t, s, InitSegment)
	if r.Code != 200 || r.Body.String() != string(testVideoInit(1280, 720)) || r.Header().Get("Content-Type") != "video/mp4" {
		t.Fatalf("init: %d %q", r.Code, r.Body.String())
	}
	if r := get(t, s, 1); r.Code != 200 {
		t.Fatalf("seg: %d", r.Code)
	}
	rec := httptest.NewRecorder()
	s.ServePlaylist(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if !strings.Contains(rec.Body.String(), `#EXT-X-MAP:URI="`+s.scopeMediaName(InitSegmentName)+`"`) || !strings.Contains(rec.Body.String(), "00001.m4s") {
		t.Errorf("playlist %s", rec.Body.String())
	}
}

func TestSessionUnknownDurationEventPlaylist(t *testing.T) {
	fr := newFakeRunner()
	fr.lastSeg = 2
	m := newTestManager(t, fr, config.Transcode{})
	s := startSession(t, m, remuxRequest(t, "live", 0))
	waitFor(t, "eof", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.endSeg == 2
	})
	rec := httptest.NewRecorder()
	s.ServePlaylist(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	b := rec.Body.String()
	if !strings.Contains(b, "EVENT") || strings.Count(b, "#EXTINF") != 3 || !strings.Contains(b, "ENDLIST") {
		t.Errorf("event playlist:\n%s", b)
	}
}

func TestMaxTranscodes(t *testing.T) {
	fr := newFakeRunner()
	m := newTestManager(t, fr, config.Transcode{MaxTranscodes: 1})
	startSession(t, m, transcodeRequest(t, "t1"))
	if _, err := m.StartHLS(context.Background(), transcodeRequest(t, "t2")); !errors.Is(err, ErrTooManyTranscodes) {
		t.Fatalf("err = %v", err)
	}
	// Remuxes are not limited, and the same ID may restart.
	startSession(t, m, remuxRequest(t, "r1", time.Hour))
	startSession(t, m, transcodeRequest(t, "t1"))
	if len(m.Sessions()) != 2 {
		t.Errorf("sessions = %d", len(m.Sessions()))
	}
	m.UpdateConfig(config.Transcode{MaxTranscodes: 0})
	startSession(t, m, transcodeRequest(t, "t2"))
}

func TestSessionReplaceSameID(t *testing.T) {
	fr := newFakeRunner()
	m := newTestManager(t, fr, config.Transcode{})
	a := startSession(t, m, remuxRequest(t, "same", time.Hour))
	pa := fr.lastProc()
	b := startSession(t, m, remuxRequest(t, "same", time.Hour))
	if a == b {
		t.Fatal("same session returned")
	}
	if !pa.wasKilled() {
		t.Error("replaced session's ffmpeg still running")
	}
	if _, err := os.Stat(a.dir); !os.IsNotExist(err) {
		t.Error("replaced session dir not removed")
	}
	if got, _ := m.Session("same"); got != core.HLSSession(b) {
		t.Error("lookup returns the old session")
	}
	if r := get(t, a, 0); r.Code != http.StatusGone {
		t.Errorf("closed session served %d", r.Code)
	}
}

func TestIdleReaping(t *testing.T) {
	fr := newFakeRunner()
	m := newTestManager(t, fr, config.Transcode{}, WithIdleTimeout(150*time.Millisecond))
	s := startSession(t, m, remuxRequest(t, "idle", time.Hour))
	p := fr.lastProc()
	waitFor(t, "reaping", func() bool { _, ok := m.Session("idle"); return !ok })
	if !p.wasKilled() {
		t.Error("ffmpeg not killed")
	}
	if _, err := os.Stat(s.dir); !os.IsNotExist(err) {
		t.Error("dir not removed")
	}
}

func TestPlaylistPollingCannotPreserveAbandonedEncoder(t *testing.T) {
	fr := newFakeRunner()
	m := newTestManager(t, fr, config.Transcode{})
	s := startSession(t, m, remuxRequest(t, "manifest-only", time.Hour))
	p := fr.lastProc()
	last := time.Now().Add(-3 * time.Minute)
	s.lastAccess.Store(last.UnixNano())
	rec := httptest.NewRecorder()
	s.ServePlaylist(rec, httptest.NewRequest("GET", "/index.m3u8", nil))
	if rec.Code != 200 {
		t.Fatal(rec.Code)
	}
	m.reapIdle(time.Now())
	if _, ok := m.Session(s.ID()); ok || !p.wasKilled() {
		t.Fatal("manifest polling preserved abandoned encoder")
	}
}

func TestStopAndClose(t *testing.T) {
	fr := newFakeRunner()
	m := newTestManager(t, fr, config.Transcode{})
	s := startSession(t, m, remuxRequest(t, "stop", time.Hour))
	p := fr.lastProc()
	m.Stop("stop")
	if !p.wasKilled() {
		t.Error("not killed")
	}
	if _, ok := m.Session("stop"); ok {
		t.Error("still registered")
	}
	if err := s.Close(); err != nil {
		t.Errorf("second close: %v", err)
	}
	s2 := startSession(t, m, remuxRequest(t, "x", time.Hour))
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	if r := get(t, s2, 0); r.Code != http.StatusGone {
		t.Errorf("after manager close: %d", r.Code)
	}
	if _, err := m.StartHLS(context.Background(), remuxRequest(t, "y", time.Hour)); err == nil {
		t.Error("StartHLS after Close succeeded")
	}
}

func TestThrottlePausesAndResumes(t *testing.T) {
	t.Run("copy", func(t *testing.T) { testThrottlePausesAndResumes(t, false) })
	t.Run("encode", func(t *testing.T) { testThrottlePausesAndResumes(t, true) })
}

func testThrottlePausesAndResumes(t *testing.T, encode bool) {
	fr := newFakeRunner()
	fr.segDelay = time.Millisecond
	m := newTestManager(t, fr, config.Transcode{}, WithBuffering(24*time.Second, 16*time.Second, 0))
	req := remuxRequest(t, "thr", time.Hour)
	if encode {
		req = transcodeRequest(t, "thr-encode")
	}
	s := startSession(t, m, req)
	p := fr.lastProc()
	waitFor(t, "pause", p.isPaused)
	s.mu.Lock()
	// A pause that does not hold is stopped and remembered at resumeAt,
	// which clears the current run. Reading s.cur unconditionally panics.
	frontier := s.resumeAt
	if s.cur != nil {
		frontier = s.cur.maxDone
	}
	s.mu.Unlock()
	// The upper bound depends on how far the poller lagged ffmpeg.
	if frontier < 4 {
		t.Errorf("paused at segment %d", frontier)
	}
	// Catch the player up one segment at a time. A single fetch of the
	// paused frontier is farther than restartLimit from the playhead, so
	// it is the encoder head: the playhead stays put and throttle never
	// resumes.
	for n := 0; n <= frontier; n++ {
		if r := get(t, s, n); r.Code != 200 {
			t.Fatalf("segment %d: %d", n, r.Code)
		}
	}
	// ffmpeg resumed and produces more.
	waitFor(t, "progress past pause", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.cur != nil && s.cur.maxDone > frontier
	})
}

func TestThrottleStopsWhenPauseUnsupported(t *testing.T) {
	fr := newFakeRunner()
	fr.segDelay = time.Millisecond
	fr.noPause = true
	m := newTestManager(t, fr, config.Transcode{}, WithBuffering(24*time.Second, 16*time.Second, 0))
	s := startSession(t, m, remuxRequest(t, "nopause", time.Hour))
	first := fr.lastProc()
	waitFor(t, "throttle stop", first.wasKilled)
	s.mu.Lock()
	resumeAt := s.resumeAt
	s.mu.Unlock()
	if resumeAt < 5 { // no upper bound: it depends on how far the poller lagged
		t.Fatalf("resumeAt = %d", resumeAt)
	}
	if fr.startCount() != 1 {
		t.Fatalf("starts = %d", fr.startCount())
	}
	// The player catches up: ffmpeg restarts at the next missing segment
	// before the player needs it.
	if r := get(t, s, resumeAt-2); r.Code != 200 {
		t.Fatal(r.Code)
	}
	waitFor(t, "restart", func() bool { return fr.startCount() == 2 })
	if got, want := argValue(fr.lastStart(), "-ss"), secs(time.Duration(resumeAt)*4*time.Second); got != want {
		t.Errorf("restarted at %s, want segment %d at %s", got, resumeAt, want)
	}
	if r := get(t, s, resumeAt+1); r.Code != 200 {
		t.Fatal(r.Code)
	}
}

// A downswitch while the primary is throttle-stopped must start once, at the
// requested segment. Resuming the old lead first and then restarting counted
// two runs (TestIntegrationAdaptiveRapidMediaHandoff/dash: "handoff used 3").
func TestRungSwitchDoesNotResumeThrottleBeforeRestart(t *testing.T) {
	fr := newFakeRunner()
	fr.segDelay = time.Millisecond
	fr.noPause = true
	m := newTestManager(t, fr, config.Transcode{ABRLadder: true}, WithBuffering(24*time.Second, 16*time.Second, 0), withRungDwell(0))
	s := startSession(t, m, ladderEncodeRequest(t, "handoff", 10*time.Minute))
	// Select the base before observing its throttle lifecycle. Ladder
	// metadata intentionally no longer creates an eager process.
	if rec := get(t, s, 0); rec.Code != 200 {
		t.Fatalf("initial base segment: %d", rec.Code)
	}
	first := fr.lastProc()
	waitFor(t, "throttle stop", first.wasKilled)
	s.mu.Lock()
	resumeAt := s.resumeAt
	s.mu.Unlock()
	if resumeAt < 5 {
		t.Fatalf("resumeAt = %d", resumeAt)
	}
	if fr.startCount() != 1 {
		t.Fatalf("starts = %d", fr.startCount())
	}
	n := resumeAt - 2
	rec := httptest.NewRecorder()
	s.ServeRungSegment(rec, mediaRequest(s, httptest.NewRequest(http.MethodGet, "/", nil), n), "720p4m", n)
	if rec.Code != 200 {
		t.Fatalf("rung segment %d: %d %s", n, rec.Code, rec.Body.String())
	}
	if fr.startCount() != 2 {
		t.Fatalf("starts = %d, want 2", fr.startCount())
	}
	if got, want := argValue(fr.lastStart(), "-ss"), secs(time.Duration(n)*4*time.Second); got != want {
		t.Fatalf("restarted at %s, want segment %d at %s", got, n, want)
	}
}

func TestPruneDeletesOldSegments(t *testing.T) {
	fr := newFakeRunner()
	fr.segDelay = time.Millisecond
	m := newTestManager(t, fr, config.Transcode{}, WithBuffering(24*time.Second, 0, 20*time.Second))
	s := startSession(t, m, remuxRequest(t, "prune", time.Hour))
	waitFor(t, "encoder to pass 31", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.cur != nil && s.cur.maxDone > 31
	})
	if r := get(t, s, 30); r.Code != 200 {
		t.Fatal(r.Code)
	}
	if r := get(t, s, 31); r.Code != 200 {
		t.Fatal(r.Code)
	}
	if _, err := os.Stat(s.segPath(2)); !os.IsNotExist(err) {
		t.Error("old segment 2 not pruned")
	}
	if _, err := os.Stat(s.segPath(28)); err != nil {
		t.Error("recent segment 28 pruned")
	}
	// A pruned segment is produced again on demand.
	if r := get(t, s, 2); r.Code != 200 || !strings.Contains(r.Body.String(), "segment 2") {
		t.Fatalf("re-produce: %d", r.Code)
	}
}

func TestConcurrentSegmentRequests(t *testing.T) {
	fr := newFakeRunner()
	fr.segDelay = 2 * time.Millisecond
	m := newTestManager(t, fr, config.Transcode{})
	s := startSession(t, m, remuxRequest(t, "conc", time.Hour))
	var wg sync.WaitGroup
	errs := make(chan string, 64)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			base := g * 37
			for i := 0; i < 5; i++ {
				n := base + i
				// Requests overtaken by a newer far request are told to retry.
				if r := get(t, s, n); r.Code != 200 && r.Code != http.StatusBadGateway && r.Code != http.StatusServiceUnavailable {
					errs <- fmt.Sprintf("segment %d: %d", n, r.Code)
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Error(e)
	}
}

func TestStartHLSValidation(t *testing.T) {
	fr := newFakeRunner()
	m := newTestManager(t, fr, config.Transcode{})
	ctx := context.Background()
	req := remuxRequest(t, "", time.Hour)
	req.InputURL = ""
	if _, err := m.StartHLS(ctx, req); err == nil {
		t.Error("empty input accepted")
	}
	req = remuxRequest(t, "", time.Hour)
	req.Decision = core.Decision{}
	if _, err := m.StartHLS(ctx, req); err == nil {
		t.Error("empty decision accepted")
	}
	// Direct play decisions are remuxed; empty IDs are generated.
	req = remuxRequest(t, "", time.Hour)
	req.Decision = Decide(req.Info, appleTV, allow(), Policy{})
	req.Decision.Kind = core.DecisionDirectPlay
	s := startSession(t, m, req)
	if s.ID() == "" || s.Decision().Kind != core.DecisionRemux {
		t.Errorf("id %q decision %+v", s.ID(), s.Decision())
	}
	fr.startError = errors.New("exec: no such file")
	if _, err := m.StartHLS(ctx, remuxRequest(t, "z", time.Hour)); err == nil {
		t.Error("start error not returned")
	}
	if _, ok := m.Session("z"); ok {
		t.Error("failed session registered")
	}
}

func TestManagerBasics(t *testing.T) {
	fr := newFakeRunner()
	m := newTestManager(t, fr, config.Transcode{HWAccel: "none", RemoteMaxBitrateKbps: 3000})
	if m.Version() != "7.1-fake" {
		t.Errorf("version %q", m.Version())
	}
	if hw := m.HWAccel(); hw.Name != AccelNone || !contains(hw.Encoders, "libx264") {
		t.Errorf("hw %+v", hw)
	}
	pol := m.Policy()
	if pol.RemoteMaxBitrateKbps != 3000 || pol.HEVCEncoder || pol.HEVCHardware {
		t.Errorf("policy %+v", pol)
	}
	mp4 := mustParse(t, "mp4_h264_aac.json")
	if d := m.Decide(mp4, withRemote(appleTV), allow()); d.Kind != core.DecisionTranscode {
		t.Errorf("remote cap not applied: %+v", d)
	}
	fr.probeJSON = []string{string(loadGolden(t, "mp4_h264_aac.json"))}
	info, err := m.Probe(context.Background(), "http://h/x")
	if err != nil || info.Container != "mp4" {
		t.Fatalf("probe %v %+v", err, info)
	}
	if m.FFmpegPath() == "" || m.FFprobePath() == "" {
		t.Error("paths empty")
	}
	var out strings.Builder
	if err := m.ExtractSubtitle(context.Background(), "http://h/x", 2, "pgs", &out); !errors.Is(err, ErrImageSubtitle) {
		t.Errorf("image subtitle err %v", err)
	}
}

func TestNewStaleCleanupAndNoFFmpeg(t *testing.T) {
	dir := t.TempDir()
	stale := dir + "/s-old-1234"
	if err := os.MkdirAll(stale, 0o755); err != nil {
		t.Fatal(err)
	}
	keep := dir + "/other"
	_ = os.MkdirAll(keep, 0o755)
	fr := newFakeRunner()
	newTestManager(t, fr, config.Transcode{TempDir: dir})
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Error("stale session dir kept")
	}
	if _, err := os.Stat(keep); err != nil {
		t.Error("unrelated dir removed")
	}
	_, err := New(config.Transcode{FFmpegPath: dir + "/missing"}, nil, WithRunner(fr))
	if !errors.Is(err, ErrFFmpegNotFound) {
		t.Errorf("err = %v", err)
	}
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestSessionRejectsHEVCWithoutCompatibleEncoder(t *testing.T) {
	fr := newFakeRunner()
	m := newTestManager(t, fr, config.Transcode{})
	m.editTestState(func(st *hardwareState) {
		st.hw = core.HWAccel{Name: AccelNone}
		st.feat = features{
			encoders:      map[string]bool{"libx264": true},
			filters:       map[string]bool{"zscale": true, "tonemap": true, "scale": true},
			filtersProbed: true,
		}
	})

	req := transcodeRequest(t, "hevc-encoder-required")
	req.Decision.VideoCodec = "hevc"
	req.Decision.VideoCopy = false
	_, err := m.StartHLS(context.Background(), req)
	var graphErr *GraphError
	if !errors.As(err, &graphErr) {
		t.Fatalf("StartHLS error = %v, want an HEVC graph error", err)
	}
	if n := fr.startCount(); n != 0 {
		t.Fatalf("ffmpeg starts = %d, want 0", n)
	}
}

func sessionStartedCopy(fr *fakeRunner, sessionID string) bool {
	fr.mu.Lock()
	defer fr.mu.Unlock()
	needle := "s-" + sessionID + "-"
	for _, args := range fr.starts {
		joined := strings.Join(args, " ")
		if (strings.Contains(joined, "/"+needle) || strings.Contains(joined, `\`+needle)) && argValue(args, "-c:v") == "copy" {
			return true
		}
	}
	return false
}

// The transcode cap counts encoders, not decisions: a copy session whose
// run encodes (a fast-start ramp or a lower rung) holds a slot, and a copy
// session started at the cap plays plainly rather than encoding past it.
func TestMaxTranscodesCountsEncodingCopySessions(t *testing.T) {
	fr := newFakeRunner()
	cfg := fastStartConfig()
	cfg.MaxTranscodes, cfg.ABRLadder, cfg.ABRLadderUnderCopy = 1, true, true
	m := newTestManager(t, fr, cfg)
	startSession(t, m, transcodeRequest(t, "t1"))
	// At the cap the copy session still starts, without the encoded ramp
	// or lower rungs.
	s := startSession(t, m, remuxRequest(t, "r1", 10*time.Minute))
	// t1 can chain another encode after r1 starts. The copy is r1's run,
	// not whichever ffmpeg happened to start last.
	if !sessionStartedCopy(fr, "r1") {
		t.Fatalf("capped copy session did not start with -c:v copy; last %q", fr.lastStart())
	}
	if n := len(s.Rungs()); n != 1 {
		t.Errorf("rungs at the cap = %d, want the primary only", n)
	}

	fr2 := newFakeRunner()
	m2 := newTestManager(t, fr2, config.Transcode{MaxTranscodes: 1, ABRLadder: true, ABRLadderUnderCopy: true})
	s2 := startSession(t, m2, remuxRequest(t, "r2", 10*time.Minute))
	if len(s2.Rungs()) < 2 {
		t.Fatalf("under-copy ladder missing: %+v", s2.Rungs())
	}
	if _, err := m2.StartHLS(context.Background(), transcodeRequest(t, "t2")); err != nil {
		t.Fatalf("copy session blocked a transcode: %v", err)
	}
	m2.Stop("t2")
	rec := httptest.NewRecorder()
	s2.ServeRungSegment(rec, mediaRequest(s2, httptest.NewRequest(http.MethodGet, "/720p4m/00001.ts", nil), 1), "720p4m", 1)
	if rec.Code != 200 {
		t.Fatalf("rung segment: %d", rec.Code)
	}
	if _, err := m2.StartHLS(context.Background(), transcodeRequest(t, "t3")); !errors.Is(err, ErrTooManyTranscodes) {
		t.Fatalf("a copy session encoding a lower rung did not count: err = %v", err)
	}
}

func TestPausedSessionSurvivesPhoneCallAndStillExpires(t *testing.T) {
	for _, resume := range []bool{false, true} {
		t.Run(fmt.Sprint(resume), func(t *testing.T) {
			fr := newFakeRunner()
			m := newTestManager(t, fr, config.Transcode{})
			s := startSession(t, m, remuxRequest(t, "phone-call", time.Hour))
			s.PlaybackState("paused")
			m.reapIdle(time.Now().Add(5 * time.Minute))
			if _, ok := m.Session(s.ID()); !ok {
				t.Fatal("paused session reaped during phone call")
			}
			if resume {
				s.PlaybackState("playing")
				s.lastAccess.Store(time.Now().Add(-3 * time.Minute).UnixNano())
				m.reapIdle(time.Now())
			} else {
				m.reapIdle(time.Now().Add(core.PausedSessionRetention + time.Minute))
			}
			if _, ok := m.Session(s.ID()); ok {
				t.Fatal("abandoned session retained indefinitely")
			}
		})
	}
}

// The encoder can be hundreds of segments past the segment the client is
// still waiting on. A fetch of that leading edge must not become the
// playhead: eviction would delete the waiting segment before it is served.
func TestPrefetchDoesNotEvictTheWaitingSegment(t *testing.T) {
	fr := newFakeRunner()
	fr.segDelay = time.Millisecond
	m := newTestManager(t, fr, config.Transcode{}, WithBuffering(24*time.Second, 10*time.Minute, 20*time.Second))
	s := startSession(t, m, remuxRequest(t, "playhead", time.Hour))
	waitFor(t, "segment 40", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.cur != nil && s.cur.maxDone >= 40
	})
	hold := &holdResponse{got: make(chan struct{}), rel: make(chan struct{})}
	done := make(chan struct{})
	go func() {
		defer close(done)
		req := httptest.NewRequest(http.MethodGet, "/seg/0", nil)
		s.ServeSegment(hold, mediaRequest(s, req, 0), 0)
	}()
	select {
	case <-hold.got:
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for segment 0 to be served")
	}
	if r := get(t, s, 40); r.Code != 200 {
		t.Fatalf("segment 40: %d %s", r.Code, r.Body.String())
	}
	if _, err := os.Stat(s.segPath(0)); err != nil {
		t.Fatalf("segment 0 evicted while the client was still fetching it: %v", err)
	}
	s.mu.Lock()
	playhead := s.lastReq
	s.mu.Unlock()
	if playhead > 5 {
		t.Fatalf("playhead = %d, a leading-edge fetch moved it", playhead)
	}
	close(hold.rel)
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("segment 0 request did not finish")
	}
	if hold.code != 0 && hold.code != 200 {
		t.Fatalf("segment 0: %d", hold.code)
	}
}

// Reaching the forced-key cap starts the next run only when the client is
// near it. Otherwise the cap is 400 segments ahead of a resume and the new
// run's window replaces the one the client asked for.
func TestForcedKeyCapDoesNotChainAheadOfPlayhead(t *testing.T) {
	m := newTestManager(t, newFakeRunner(), config.Transcode{}, WithBuffering(24*time.Second, 2*time.Minute, 3*time.Minute))
	done := make(chan struct{})
	close(done)
	p := &fakeProc{done: done, kill: make(chan struct{})}
	s := &Session{
		m:        m,
		log:      slog.New(slog.DiscardHandler),
		segDur:   4 * time.Second,
		total:    1357,
		endSeg:   -1,
		info:     core.MediaInfo{Duration: 90 * time.Minute},
		lastReq:  175,
		resumeAt: -1,
		changed:  make(chan struct{}),
		cur: &run{
			seq: 4, startSeg: 177, maxDone: 576, produced: 400,
			planEnd: 577, proc: p, mode: ModeTranscode,
		},
	}
	s.mu.Lock()
	s.progressedLocked(s.cur)
	resume, cur := s.resumeAt, s.cur
	s.mu.Unlock()
	s.watchers.Wait()
	if cur != nil {
		t.Fatal("encoder kept running at a segment cap the player has not reached")
	}
	if resume != 577 {
		t.Fatalf("resumeAt = %d, want 577", resume)
	}
}

// A resume seek stays the playhead after the encoder has run past it.
// Fetching the encoder head must not evict the segment the client is on.
func TestEncoderHeadFetchKeepsTheResumeSegment(t *testing.T) {
	fr := newFakeRunner()
	fr.segDelay = 20 * time.Millisecond
	m := newTestManager(t, fr, config.Transcode{}, WithBuffering(24*time.Second, 2*time.Minute, 3*time.Minute))
	s := startSession(t, m, remuxRequest(t, "resume-head", time.Hour))
	if r := get(t, s, 175); r.Code != 200 {
		t.Fatalf("segment 175: %d %s", r.Code, r.Body.String())
	}
	waitFor(t, "encoder throttled past the resume point", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.cur != nil && s.cur.paused && s.cur.maxDone > 175+s.aheadLimit()
	})
	s.mu.Lock()
	head := s.cur.maxDone
	s.mu.Unlock()
	if r := get(t, s, head); r.Code != 200 {
		t.Fatalf("segment %d: %d %s", head, r.Code, r.Body.String())
	}
	if _, err := os.Stat(s.segPath(175)); err != nil {
		t.Fatalf("resume segment evicted: %v", err)
	}
	s.mu.Lock()
	playhead := s.lastReq
	s.mu.Unlock()
	if playhead > 175+s.restartLimit() {
		t.Fatalf("playhead = %d, encoder head moved it", playhead)
	}
}

func TestPausedHLSCopyLimitsReadAheadWithoutLosingResumeDemand(t *testing.T) {
	m := newTestManager(t, newFakeRunner(), config.Transcode{}, WithBuffering(2*time.Minute, 2*time.Minute, 3*time.Minute))
	req := remuxRequest(t, "pause-lead", time.Hour)
	p := &fakeProc{}
	s := &Session{
		m:        m,
		log:      slog.New(slog.DiscardHandler),
		proto:    core.ProtocolHLS,
		segDur:   4 * time.Second,
		info:     req.Info,
		decision: req.Decision,
		cur:      &run{maxDone: 7, produced: 8, proc: p},
	}
	s.throttleLocked()
	if p.paused {
		t.Fatal("copy throttled inside the normal lead while playing")
	}
	s.PlaybackState("paused")
	s.throttleLocked()
	if !p.paused {
		t.Fatal("paused copy continued reading far ahead")
	}
	s.beginFetchLocked(0, 6)
	s.throttleLocked()
	if p.paused {
		t.Fatal("media demand before the playing report did not wake the copy")
	}
	s.cur.maxDone = 12
	s.throttleLocked()
	if !p.paused {
		t.Fatal("copy did not suspend again after filling the buffer")
	}
	s.PlaybackState("playing")
	s.throttleLocked()
	if p.paused || s.cur.proc != p {
		t.Fatal("resume did not restore the normal lead on the same encoder")
	}
}

// Pause that does not stop the encoder used to leave the lead at the
// encoder head. The next poll stops the run and resumes inside the window.
func TestPauseThatKeepsWritingStopsAtThePlayhead(t *testing.T) {
	m := newTestManager(t, newFakeRunner(), config.Transcode{}, WithBuffering(24*time.Second, 2*time.Minute, 3*time.Minute))
	done := make(chan struct{})
	close(done)
	p := &fakeProc{done: done, kill: make(chan struct{}), paused: true}
	s := &Session{
		m:        m,
		log:      slog.New(slog.DiscardHandler),
		segDur:   4 * time.Second,
		info:     core.MediaInfo{Duration: 90 * time.Minute},
		lastReq:  359,
		resumeAt: -1,
		changed:  make(chan struct{}),
		cur: &run{
			startSeg: 359, maxDone: 639, produced: 280,
			paused: true, pausedDone: 390, proc: p,
		},
	}
	s.mu.Lock()
	s.throttleLocked()
	resume, cur := s.resumeAt, s.cur
	s.mu.Unlock()
	s.watchers.Wait()
	if cur != nil {
		t.Fatal("encoder kept writing after pause failed to hold")
	}
	if resume != 359+s.aheadLimit() {
		t.Fatalf("resumeAt = %d, want %d", resume, 359+s.aheadLimit())
	}
}

type holdResponse struct {
	hdr  http.Header
	code int
	got  chan struct{}
	rel  chan struct{}
	once sync.Once
}

func (h *holdResponse) Header() http.Header {
	if h.hdr == nil {
		h.hdr = make(http.Header)
	}
	return h.hdr
}

func (h *holdResponse) WriteHeader(code int) { h.code = code }

func (h *holdResponse) Write(p []byte) (int, error) {
	h.once.Do(func() { close(h.got) })
	<-h.rel
	return len(p), nil
}

// mediaRequest follows the resource namespace advertised by a concrete session.
// Fakes and DASH retain their own URI contracts.
func mediaRequest(hs core.HLSSession, r *http.Request, n int) *http.Request {
	s, ok := hs.(*Session)
	if !ok || s.isDASH() {
		return r
	}
	r = r.Clone(r.Context())
	u := *r.URL
	name := s.segName(n)
	if n == InitSegment {
		name = s.scopeMediaName(initSegmentName(s.container))
	}
	u.Path = "/" + name
	u.RawPath = ""
	r.URL = &u
	return r
}

func TestArchivePublishesFullVODBeforeRemuxAndRetunesOnFarFetch(t *testing.T) {
	fr := newFakeRunner()
	fr.segDelay, fr.lastSeg = 50*time.Millisecond, 449
	now := time.Date(2026, 11, 25, 12, 0, 0, 0, time.UTC)
	m := newTestManager(t, fr, config.Transcode{}, withNow(func() time.Time { return now }),
		WithBuffering(24*time.Second, 4*time.Second, 4*time.Second))
	req := core.HLSRequest{
		SessionID: "archive-vod", InputURL: "http://127.0.0.1:1/range", ArchiveInput: true,
		Info:            core.MediaInfo{Duration: 30 * time.Minute, Streams: []core.StreamInfo{{Type: "audio", Codec: "aac"}}},
		Decision:        core.Decision{Kind: core.DecisionRemux, AudioCopy: true, AudioStream: 0, Container: ContainerMPEGTS},
		SegmentDuration: 4 * time.Second,
	}
	var mu sync.Mutex
	var offsets []time.Duration
	active := 0
	req.OpenArchiveRange = func(_ context.Context, offset time.Duration) (core.ArchiveRangeInput, error) {
		mu.Lock()
		defer mu.Unlock()
		if active != 0 {
			return core.ArchiveRangeInput{}, errors.New("previous archive input is still open")
		}
		active++
		offsets = append(offsets, offset)
		return core.ArchiveRangeInput{URL: req.InputURL, Release: func() {
			mu.Lock()
			defer mu.Unlock()
			active--
		}}, nil
	}
	s := startSession(t, m, req)
	playlist := func() string {
		rec := httptest.NewRecorder()
		s.ServePlaylist(rec, httptest.NewRequest(http.MethodGet, "/index.m3u8", nil))
		return rec.Body.String()
	}
	body := playlist()
	if s.ArchiveRangeComplete() || strings.Count(body, "#EXTINF:") != 450 ||
		!strings.Contains(body, "#EXT-X-PLAYLIST-TYPE:VOD\n") ||
		!strings.HasSuffix(body, "#EXT-X-ENDLIST\n") {
		t.Fatal("archive did not publish a full 450-segment VOD while the remux was running")
	}
	if near := get(t, s, 0); near.Code != http.StatusOK {
		t.Fatalf("first segment status = %d", near.Code)
	}
	if far := get(t, s, 448); far.Code != http.StatusOK {
		t.Fatalf("far segment status = %d", far.Code)
	}
	if seek := fr.lastStart(); hasArg(seek, "-ss") || argValue(seek, "-t") != "8.000" {
		t.Fatal("the replacement should already start at the seek position and cover the remaining eight seconds")
	}
	waitFor(t, "archive connection released", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return active == 0
	})
	if buffered := get(t, s, 0); buffered.Code != http.StatusOK || playlist() != body {
		t.Fatal("archive seek lost buffered media or changed the advertised timeline")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(offsets) != 2 || offsets[0] != 0 || offsets[1] != 448*4*time.Second {
		t.Fatalf("archive opens at %v", offsets)
	}
}
