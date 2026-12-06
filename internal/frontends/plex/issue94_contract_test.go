package plex

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/braedonsaunders/ether/internal/config"
	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/kindstream"
	"github.com/braedonsaunders/ether/internal/playback"
	"github.com/braedonsaunders/ether/internal/resolver"
	"github.com/braedonsaunders/ether/internal/transcode"
)

// This independent wire fixture follows the public Plezy contract inspected at
// 1dd75b3e5e95913cdaa5b8c22911490e72dfb7c5; it is not a client implementation.
type issue94Indexer struct{ releases []core.Release }

func (i *issue94Indexer) Name() string { return "offline" }
func (i *issue94Indexer) Search(context.Context, core.SearchRequest) ([]core.Release, error) {
	return i.releases, nil
}
func (i *issue94Indexer) FetchNZB(_ context.Context, r core.Release) ([]byte, error) {
	return []byte(r.ID), nil
}

type issue94Source struct {
	*bytes.Reader
	id string
}

func (s *issue94Source) Size() int64       { return int64(s.Len()) }
func (s *issue94Source) Name() string      { return s.id + ".mkv" }
func (s *issue94Source) ReleaseID() string { return s.id }
func (s *issue94Source) Close() error      { return nil }

type issue94Engine struct{}

func (issue94Engine) Open(_ context.Context, id string, _ []byte) (core.MediaSource, error) {
	if issue94DeadRelease != "" && id == issue94DeadRelease {
		if issue94DeadErr != nil {
			return nil, issue94DeadErr
		}
		return nil, core.ErrNotFound
	}
	return &issue94Source{bytes.NewReader(bytes.Repeat([]byte("x"), 65536)), id}, nil
}
func (issue94Engine) Prefetch(context.Context, string, []byte, int64, int64) error { return nil }

type issue94Transcoder struct{ *fakeTranscoder }

func (tr *issue94Transcoder) Decide(info core.MediaInfo, caps core.ClientCaps, opts core.DecideOptions) core.Decision {
	return transcode.Decide(info, caps, opts, transcode.Policy{})
}

func issue94Fixture(t *testing.T, with720 bool, profile string, opts ...func(*testServerDeps)) (*fixture, *playback.Manager) {
	t.Helper()
	cfg := config.Defaults(t.TempDir())
	if profile != "default" {
		cfg.Quality.Default = "test"
		min := 0
		if profile == "min1080" || profile == "min1080fb" {
			min = 1080
		}
		cfg.Quality.Profiles = []core.QualityProfile{{Name: "test", MinHeight: min, MaxHeight: 1080, FallbackBelowMin: profile == "min1080fb"}}
		cfg.Quality.Rules = nil
		cfg.Quality.DefaultAway = ""
	}
	releases := []core.Release{{ID: "hd", GUID: "hd", Indexer: "offline", Name: "Fjord.Harbor.1999.1080p.WEB-DL.H264-GRP", Size: 8000 << 20, PubDate: time.Now().Add(-24 * time.Hour), NZBURL: "offline"}}
	if with720 {
		releases = append(releases, core.Release{ID: "sd", GUID: "sd", Indexer: "offline", Name: "Fjord.Harbor.1999.720p.WEB-DL.H264-GRP", Size: 2000 << 20, PubDate: time.Now().Add(-24 * time.Hour), NZBURL: "offline"})
	}
	rs := resolver.New(&issue94Indexer{releases}, nil, nil, cfg, resolver.Options{})
	t.Cleanup(func() { rs.Close() })
	fixtureOpts := append([]func(*testServerDeps){func(d *testServerDeps) { d.DisableEnrichment = true }}, opts...)
	f := newFixture(fixtureOpts...)
	tr := &issue94Transcoder{newFakeTranscoder(core.Decision{})}
	mgr, err := playback.New(playback.Deps{Catalog: f.catalog, Resolver: rs, Engine: issue94Engine{}, Transcoder: tr, SelectProfile: func(c core.ClientCaps, u *core.User, _ string) core.QualityProfile { return rs.ProfileFor(c, u) }, NativeProbe: func(_ context.Context, s core.MediaSource) (*core.MediaInfo, error) {
		info := sampleInfo
		info.Streams = append([]core.StreamInfo(nil), sampleInfo.Streams...)
		if s.ReleaseID() == "sd" {
			info.Streams[0].Height = 720
			info.Streams[0].Width = 1280
			info.BitrateKbps = 1800
		}
		return &info, nil
	}}, cfg, playback.Options{SessionSurface: func(surface string) string {
		if surface == "plex" {
			return ""
		}
		return surface
	}, DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	f.srv.setPlayback(mgr)
	f.srv.setTranscoder(tr)
	t.Cleanup(func() { f.srv.Close(); mgr.Close() })
	return f, mgr
}
func issue94Query(id string, kbps int) string {
	q := url.Values{"path": {"/library/metadata/1000000000000550"}, "mediaIndex": {"0"}, "partIndex": {"0"}, "protocol": {"hls"}, "hasMDE": {"1"}, "fastSeek": {"1"}, "directPlay": {"0"}, "directStream": {"0"}, "location": {"lan"}, "session": {id}, "videoResolution": {"1280x720"}, "videoQuality": {"60"}, "subtitles": {"none"}, "X-Plex-Session-Identifier": {"play-id"}, "X-Plex-Client-Profile-Extra": {fmt.Sprintf("add-limitation(scope=videoCodec&scopeName=*&type=upperBound&name=video.bitrate&value=%d&replace=true)+add-transcode-target(type=videoProfile&context=streaming&protocol=hls&container=mp4&videoCodec=h264&audioCodec=aac)", kbps)}}
	return q.Encode()
}
func TestIssue94PlezySequence(t *testing.T) {
	for _, profile := range []string{"default", "open", "min1080"} {
		for _, alt := range []bool{false, true} {
			for _, kbps := range []int{2000, 3000, 4000} {
				for _, switching := range []bool{false, true} {
					name := fmt.Sprintf("%s/alt=%t/kbps=%d/switch=%t", profile, alt, kbps, switching)
					t.Run(name, func(t *testing.T) {
						f, m := issue94Fixture(t, alt, profile)
						hdr := []string{"X-Plex-Client-Identifier", "phone", "X-Plex-Session-Identifier", "play-id", "Accept", "application/json"}
						if switching {
							origQ := url.Values{"path": {"/library/metadata/1000000000000550"}, "session": {"trans-id"}, "protocol": {"hls"}, "directPlay": {"1"}, "directStream": {"1"}}
							original := f.get(t, "/video/:/transcode/universal/decision?"+origQ.Encode(), hdr...)
							if original.Code != 200 {
								t.Fatalf("original decision %d", original.Code)
							}
							r := f.get(t, "/library/parts/1000000000000550/1759276800/file.mkv", append(hdr, "Range", "bytes=0-9")...)
							if r.Code != 206 {
								t.Fatalf("original part %d %s", r.Code, r.Body.String())
							}
							if _, ok := m.SessionFor(ownerUser.ID, "phone", fightClub.Key); !ok {
								t.Fatal("no original session")
							}
							r = f.get(t, "/:/timeline?ratingKey=1000000000000550&state=stopped&time=1000&duration=8340000", hdr...)
							if r.Code != 200 {
								t.Fatalf("timeline %d", r.Code)
							}
						}
						q := issue94Query("trans-id", kbps)
						d := f.get(t, "/video/:/transcode/universal/decision?"+q, hdr...)
						start := f.get(t, "/video/:/transcode/universal/start.m3u8?"+q, hdr...)
						ps, ok := m.SessionFor(ownerUser.ID, "phone", fightClub.Key)
						release := "none"
						if ok && ps.Resolution != nil {
							release = ps.Resolution.Release.ID
						}
						var response struct {
							MediaContainer struct {
								GeneralCode int    `json:"generalDecisionCode"`
								GeneralText string `json:"generalDecisionText"`
							} `json:"MediaContainer"`
						}
						if err := json.Unmarshal(d.Body.Bytes(), &response); err != nil {
							t.Fatal(err)
						}
						if d.Code != 200 {
							t.Fatalf("decision HTTP %d", d.Code)
						}
						if alt {
							if start.Code != 200 || release != "sd" {
								t.Fatalf("expected 720 source and HLS: start=%d release=%s decision=%d %s", start.Code, release, response.MediaContainer.GeneralCode, response.MediaContainer.GeneralText)
							}
						} else {
							// With no 720p alternative, transcode the healthy 1080p source.
							// A quality slider must not make a playable title unavailable.
							if start.Code != 200 || release != "hd" || response.MediaContainer.GeneralCode != 1001 {
								t.Fatalf("expected 1080 source transcoded to HLS: start=%d release=%s decision=%d %s", start.Code, release, response.MediaContainer.GeneralCode, response.MediaContainer.GeneralText)
							}
						}
						t.Logf("decision HTTP=%d general=%d text=%q diagnostic start=%d release=%s", d.Code, response.MediaContainer.GeneralCode, response.MediaContainer.GeneralText, start.Code, release)
					})
				}
			}
		}
	}
}

// A mobile client (Plezy on Android) that explicitly declares a height cap gets
// a source copy at that height when one exists; the cap alone never forces it.
func TestIssue94MobileCappedCopy(t *testing.T) {
	mobile := []string{"X-Plex-Client-Identifier", "phone", "X-Plex-Session-Identifier", "play-id", "Accept", "application/json",
		"X-Plex-Product", "Plezy", "X-Plex-Platform", "Android", "X-Plex-Device", "SM-S928B", "X-Plex-Device-Name", "S24 Ultra", "X-Plex-Version", "2.26.0"}
	cases := []struct {
		name    string
		profile string
		alt     bool
		capped  bool
		want    string
	}{
		{"cap720 with 720 copy, fallback profile", "min1080fb", true, true, "sd"},
		{"cap720 without 720 copy", "min1080fb", false, true, "hd"},
		{"cap720 with 720 copy, min1080 profile", "min1080", true, true, "sd"},
		{"no explicit cap", "min1080fb", true, false, "hd"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f, m := issue94Fixture(t, c.alt, c.profile)
			q := issue94Query("trans-id", 2000)
			if !c.capped {
				v, _ := url.ParseQuery(q)
				v.Del("videoResolution")
				v.Del("X-Plex-Client-Profile-Extra")
				q = v.Encode()
			}
			f.get(t, "/video/:/transcode/universal/decision?"+q, mobile...)
			start := f.get(t, "/video/:/transcode/universal/start.m3u8?"+q, mobile...)
			ps, ok := m.SessionFor(ownerUser.ID, "phone", fightClub.Key)
			release := "none"
			if ok && ps.Resolution != nil {
				release = ps.Resolution.Release.ID
			}
			if start.Code != 200 || release != c.want {
				t.Fatalf("want release %s: start=%d release=%s", c.want, start.Code, release)
			}
		})
	}
}

// issue94DeadRelease makes the fixture engine fail to open that release.
var issue94DeadRelease string

// issue94DeadErr is the error that release's open fails with (default not found).
var issue94DeadErr error

// issue94MobileHeaders returns Plezy-on-Android request headers for a device.
func issue94MobileHeaders(client string) []string {
	return []string{"X-Plex-Client-Identifier", client, "X-Plex-Session-Identifier", "play-id", "Accept", "application/json",
		"X-Plex-Product", "Plezy", "X-Plex-Platform", "Android", "X-Plex-Device", "SM-S928B", "X-Plex-Device-Name", "S24 Ultra", "X-Plex-Version", "2.26.0"}
}

// A mobile client that drops to a 720 cap in the middle of a 1080p play (new
// start at offset > 0) keeps the 1080p copy it was playing, whether or not the
// old transcode was stopped first; a fresh play, another device, an expired
// window or a dead previous copy apply the declared height instead.
func TestIssue94MobileCapMidStreamKeepsCopy(t *testing.T) {
	const stopRoute = "/video/:/transcode/universal/stop?session=trans-id"
	const timelineStop = "/:/timeline?ratingKey=1000000000000550&state=stopped&time=600000&duration=8340000"
	cases := []struct {
		name    string
		before  []string // requests sent between the 1080p play and the capped start
		offset  string
		client  string
		wait    time.Duration
		dead    bool
		deadErr error
		cancel  bool
		want    string
	}{
		{name: "no stop", offset: "600", want: "hd"},
		{name: "transcode stop first", before: []string{stopRoute}, offset: "600", want: "hd"},
		{name: "timeline stopped first", before: []string{timelineStop}, offset: "600", want: "hd"},
		{name: "timeline stopped and transcode stop", before: []string{timelineStop, stopRoute}, offset: "600", want: "hd"},
		{name: "offset 0 is a fresh play", before: []string{stopRoute}, offset: "0", want: "sd"},
		{name: "no offset is a fresh play", before: []string{stopRoute}, offset: "", want: "sd"},
		{name: "another device", before: []string{stopRoute}, offset: "600", client: "phone2", want: "sd"},
		{name: "after the window", before: []string{stopRoute}, offset: "600", wait: midStreamCapWindow + time.Minute, want: "sd"},
		{name: "previous release dead", before: []string{stopRoute}, offset: "600", dead: true, want: "sd"},
		{name: "reopen times out", before: []string{stopRoute}, offset: "600", dead: true, deadErr: fmt.Errorf("open: %w", context.DeadlineExceeded), want: "sd"},
		{name: "reopen refused by the plugin", before: []string{stopRoute}, offset: "600", dead: true, deadErr: fmt.Errorf("open: %w", kindstream.ErrPluginAnswer), want: "sd"},
		{name: "reopen stalls", before: []string{stopRoute}, offset: "600", dead: true, deadErr: errors.New("source stalled"), want: "sd"},
		{name: "caller context cancelled", before: []string{stopRoute}, offset: "600", dead: true, deadErr: context.Canceled, cancel: true, want: "hd"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var mu sync.Mutex
			now := time.Now()
			clock := func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
			f, m := issue94Fixture(t, true, "min1080fb", func(d *testServerDeps) { setDepsNow(d, clock) })
			issue94DeadRelease = ""
			t.Cleanup(func() { issue94DeadRelease, issue94DeadErr = "", nil })
			hdr := issue94MobileHeaders("phone")
			v, _ := url.ParseQuery(issue94Query("trans-id", 2000))
			v.Del("videoResolution")
			v.Del("X-Plex-Client-Profile-Extra")
			uncapped := v.Encode()
			f.get(t, "/video/:/transcode/universal/decision?"+uncapped, hdr...)
			if r := f.get(t, "/video/:/transcode/universal/start.m3u8?"+uncapped, hdr...); r.Code != 200 {
				t.Fatalf("first start %d", r.Code)
			}
			if ps, ok := m.SessionFor(ownerUser.ID, "phone", fightClub.Key); !ok || ps.Resolution == nil || ps.Resolution.Release.ID != "hd" {
				t.Fatalf("expected 1080p copy playing first: %+v", ps)
			}
			for _, path := range c.before {
				f.get(t, path, hdr...)
			}
			mu.Lock()
			now = now.Add(c.wait + 5*time.Second)
			mu.Unlock()
			if c.dead {
				issue94DeadRelease, issue94DeadErr = "hd", c.deadErr
			}
			client := cmp.Or(c.client, "phone")
			q := issue94Query("trans-id-2", 2000)
			if c.offset != "" {
				q += "&offset=" + c.offset
			}
			hdr = issue94MobileHeaders(client)
			if c.cancel {
				// The caller gives up: the play must not switch to another copy.
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				req := httptest.NewRequest(http.MethodGet, "/video/:/transcode/universal/decision?"+q, nil).WithContext(ctx)
				req.RemoteAddr = "192.168.1.50:51000"
				req.Header.Set("X-Plex-Token", ownerToken)
				for i := 0; i+1 < len(hdr); i += 2 {
					req.Header.Set(hdr[i], hdr[i+1])
				}
				f.srv.ServeHTTP(httptest.NewRecorder(), req)
				if ps, ok := m.SessionFor(ownerUser.ID, client, fightClub.Key); ok && ps.Resolution != nil && ps.Resolution.Release.ID == "sd" {
					t.Fatal("a cancelled caller must not fall back to the 720p copy")
				}
				return
			}
			f.get(t, "/video/:/transcode/universal/decision?"+q, hdr...)
			if r := f.get(t, "/video/:/transcode/universal/start.m3u8?"+q, hdr...); r.Code != 200 {
				t.Fatalf("capped start %d", r.Code)
			}
			ps, ok := m.SessionFor(ownerUser.ID, client, fightClub.Key)
			if !ok || ps.Resolution == nil || ps.Resolution.Release.ID != c.want {
				got := "none"
				if ok && ps.Resolution != nil {
					got = ps.Resolution.Release.ID
				}
				t.Fatalf("want release %s, got %s", c.want, got)
			}
		})
	}
}

func TestIssue94SessionTiming(t *testing.T) {
	for _, transID := range []string{"old-trans", "new-trans"} {
		for _, timing := range []string{"stopped-before", "no-stop", "stale-stop-after"} {
			t.Run(transID+"/"+timing, func(t *testing.T) {
				f, m := issue94Fixture(t, true, "open")
				hdr := []string{"X-Plex-Client-Identifier", "phone", "X-Plex-Session-Identifier", "old-play", "Accept", "application/json"}
				original := url.Values{"path": {"/library/metadata/1000000000000550"}, "session": {"old-trans"}, "protocol": {"hls"}, "directPlay": {"1"}, "directStream": {"1"}}
				if r := f.get(t, "/video/:/transcode/universal/decision?"+original.Encode(), hdr...); r.Code != 200 {
					t.Fatalf("original decision %d", r.Code)
				}
				if r := f.get(t, "/library/parts/1000000000000550/1759276800/file.mkv", append(hdr, "Range", "bytes=0-9")...); r.Code != 206 {
					t.Fatalf("part %d", r.Code)
				}
				old, ok := m.SessionFor(ownerUser.ID, "phone", fightClub.Key)
				if !ok {
					t.Fatal("missing initial session")
				}
				stop := func() {
					r := f.get(t, "/:/timeline?ratingKey=1000000000000550&state=stopped&time=1000&duration=8340000", hdr...)
					if r.Code != 200 {
						t.Fatalf("stop %d", r.Code)
					}
				}
				if timing == "stopped-before" {
					stop()
				}
				q := issue94Query(transID, 3000)
				q = strings.Replace(q, "X-Plex-Session-Identifier=play-id", "X-Plex-Session-Identifier=new-play", 1)
				newHdr := []string{"X-Plex-Client-Identifier", "phone", "X-Plex-Session-Identifier", "new-play", "Accept", "application/json"}
				if r := f.get(t, "/video/:/transcode/universal/decision?"+q, newHdr...); r.Code != 200 {
					t.Fatalf("decision %d", r.Code)
				}
				r := f.get(t, "/video/:/transcode/universal/start.m3u8?"+q, newHdr...)
				if r.Code != 200 {
					t.Fatalf("start %d %s", r.Code, r.Body.String())
				}
				current, ok := m.SessionFor(ownerUser.ID, "phone", fightClub.Key)
				if !ok {
					t.Fatal("missing new session")
				}
				if current.ID == old.ID {
					t.Fatalf("oversized active source reused for 3000 kbps cap (timing=%s)", timing)
				}
				if current.Resolution == nil || current.Resolution.Release.ID != "sd" {
					t.Fatalf("expected 3000 kbps re-decision to switch to sd, got %+v", current.Resolution)
				}
				if timing == "stale-stop-after" {
					stop()
					if _, ok = m.SessionFor(ownerUser.ID, "phone", fightClub.Key); !ok {
						t.Fatal("delayed stop removed current session")
					}
					r = f.get(t, "/video/:/transcode/universal/session/"+transID+"/base/index.m3u8", newHdr...)
					if r.Code != 200 {
						t.Fatalf("stale stop killed HLS: %d", r.Code)
					}
					t.Logf("stale old-play preserved current playback; playlist HTTP=%d", r.Code)
				} else {
					t.Logf("start=%d reused=%t", r.Code, current.ID == old.ID)
				}
			})
		}
	}
}

func TestIssue94StopIdentityCompatibility(t *testing.T) {
	for _, tc := range []struct {
		name, sid, client, token string
		stopped                  bool
	}{
		{"superseded", "old", "phone", ownerToken, false},
		{"current", "new", "phone", ownerToken, true},
		{"omitted", "", "phone", ownerToken, true},
		{"unknown", "other", "phone", ownerToken, true},
		{"other client", "old", "other-phone", ownerToken, false},
		{"other viewer", "old", "phone", friendToken, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, m := issue94Fixture(t, true, "open")
			request := func(sid string) {
				q := issue94Query("trans", 3000)
				hdr := []string{"X-Plex-Client-Identifier", "phone", "X-Plex-Session-Identifier", sid, "Accept", "application/json"}
				r := f.get(t, "/video/:/transcode/universal/decision?"+q, hdr...)
				if r.Code != 200 {
					t.Fatal(r.Code)
				}
				r = f.get(t, "/video/:/transcode/universal/start.m3u8?"+q, hdr...)
				if r.Code != 200 {
					t.Fatalf("start %d", r.Code)
				}
			}
			request("old")
			request("new")
			hdr := []string{"X-Plex-Client-Identifier", tc.client, "X-Plex-Token", tc.token}
			if tc.sid != "" {
				hdr = append(hdr, "X-Plex-Session-Identifier", tc.sid)
			}
			r := f.get(t, "/:/timeline?ratingKey=1000000000000550&state=stopped&time=1000&duration=8340000", hdr...)
			if r.Code != 200 {
				t.Fatalf("stop %d", r.Code)
			}
			_, live := m.SessionFor(ownerUser.ID, "phone", fightClub.Key)
			if live == tc.stopped {
				t.Fatalf("live=%t want stopped=%t", live, tc.stopped)
			}
		})
	}
}

func TestIssue94LatePartAndDownloadDoNotReplaceOwner(t *testing.T) {
	for _, tc := range []struct{ name, method, sid, query string }{
		{"old range", "GET", "old", ""},
		{"old head", "HEAD", "old", ""},
		{"download", "GET", "download", "?download=1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, m := issue94Fixture(t, true, "open")
			decision := func(id string) {
				hdr := []string{"X-Plex-Client-Identifier", "phone", "X-Plex-Session-Identifier", id, "Accept", "application/json"}
				q := issue94Query("trans", 3000)
				r := f.get(t, "/video/:/transcode/universal/decision?"+q, hdr...)
				if r.Code != 200 {
					t.Fatal(r.Code)
				}
				r = f.get(t, "/video/:/transcode/universal/start.m3u8?"+q, hdr...)
				if r.Code != 200 {
					t.Fatal(r.Code)
				}
			}
			decision("old")
			decision("new")
			r := f.request(t, tc.method, "/library/parts/1000000000000550/1759276800/file.mkv"+tc.query, map[string]string{"X-Plex-Client-Identifier": "phone", "X-Plex-Session-Identifier": tc.sid, "Range": "bytes=0-9"})
			if r.Code != 206 {
				t.Fatalf("part=%d", r.Code)
			}
			r = f.get(t, "/:/timeline?ratingKey=1000000000000550&state=stopped&time=1000&duration=8340000", "X-Plex-Client-Identifier", "phone", "X-Plex-Session-Identifier", "old")
			if r.Code != 200 {
				t.Fatalf("stop=%d", r.Code)
			}
			if _, ok := m.SessionFor(ownerUser.ID, "phone", fightClub.Key); !ok {
				t.Fatal("late request made old stop remove replacement")
			}
			r = f.get(t, "/video/:/transcode/universal/session/trans/base/index.m3u8", "X-Plex-Client-Identifier", "phone")
			if r.Code != 200 {
				t.Fatalf("playlist=%d", r.Code)
			}
			_ = f.get(t, "/:/timeline?ratingKey=1000000000000550&state=stopped&time=1000&duration=8340000", "X-Plex-Client-Identifier", "phone", "X-Plex-Session-Identifier", "new")
			if _, ok := m.SessionFor(ownerUser.ID, "phone", fightClub.Key); ok {
				t.Fatal("current stop did not stop playback")
			}
		})
	}
}

func TestIssue94DirectPartIdentifierReuse(t *testing.T) {
	f, m := issue94Fixture(t, true, "open")
	part := func(id string) {
		r := f.get(t, "/library/parts/1000000000000550/1759276800/file.mkv", "X-Plex-Client-Identifier", "phone", "X-Plex-Session-Identifier", id, "Range", "bytes=0-9")
		if r.Code != 206 {
			t.Fatalf("part %s: %d", id, r.Code)
		}
	}
	stop := func(id string) {
		r := f.get(t, "/:/timeline?ratingKey=1000000000000550&state=stopped&time=1000&duration=8340000", "X-Plex-Client-Identifier", "phone", "X-Plex-Session-Identifier", id)
		if r.Code != 200 {
			t.Fatal(r.Code)
		}
	}
	live := func() bool { _, ok := m.SessionFor(ownerUser.ID, "phone", fightClub.Key); return ok }
	part("old")
	part("new")
	part("old")
	stop("old")
	if !live() {
		t.Fatal("late old part stole direct-play ownership")
	}
	stop("new")
	if live() {
		t.Fatal("current direct-play stop failed")
	}
	part("old")
	if !live() {
		t.Fatal("old identifier could not start new source")
	}
	stop("old")
	if live() {
		t.Fatal("reused identifier could not stop new source")
	}
}

func TestIssue94DecisionCanReusePriorIdentifier(t *testing.T) {
	f, m := issue94Fixture(t, true, "open")
	for _, id := range []string{"old", "new", "old"} {
		r := f.get(t, "/video/:/transcode/universal/decision?"+issue94Query("trans", 3000), "X-Plex-Client-Identifier", "phone", "X-Plex-Session-Identifier", id, "Accept", "application/json")
		if r.Code != 200 {
			t.Fatal(r.Code)
		}
	}
	r := f.get(t, "/:/timeline?ratingKey=1000000000000550&state=stopped&time=1000&duration=8340000", "X-Plex-Client-Identifier", "phone", "X-Plex-Session-Identifier", "old")
	if r.Code != 200 {
		t.Fatal(r.Code)
	}
	if _, ok := m.SessionFor(ownerUser.ID, "phone", fightClub.Key); ok {
		t.Fatal("authoritatively reused identifier did not stop")
	}
}
