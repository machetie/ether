package playback

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
)

type recordingChoiceResolver struct {
	core.Resolver
	mu      sync.Mutex
	records []recordedChoice
}

type recordedChoice struct {
	userID  int64
	key     core.RatingKey
	release core.Release
	// titleOnly is core.ViewerChoiceTitleOnly of the recording context.
	titleOnly bool
}

func (r *recordingChoiceResolver) RecordViewerChoice(ctx context.Context, userID int64, title *core.Title, _ string, rel core.Release, _ *core.MediaInfo) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.records = append(r.records, recordedChoice{userID: userID, key: title.Key, release: rel, titleOnly: core.ViewerChoiceTitleOnly(ctx)})
	return nil
}

func (r *recordingChoiceResolver) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.records)
}

func TestViewerVersionChoiceExactSourceBinding(t *testing.T) {
	for _, tc := range []struct {
		name    string
		binding core.SourceBinding
		want    int
	}{
		{name: "track restart", binding: core.SourceBindingRemembered},
		{name: "automatic version", binding: core.SourceBindingAuto},
		{name: "before binding", binding: core.SourceBindingUnspecified},
		{name: "viewer pick", binding: core.SourceBindingExplicit, want: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const release = "rel-720p"
			h := newHarness(t, []*fakeRelease{mkv(release, 10000, time.Minute)}, []string{release})
			rec := &recordingChoiceResolver{Resolver: h.resolver}
			h.m.deps.Resolver = rec
			caps := defaultCaps("phone")
			caps.Protocol = "plex"
			caps.MaxHeight = 720
			caps.MaxBitrateKbps = 2000

			// The restart opens the capped source by ID to preserve its
			// tracks. A concrete release ID alone doesn't imply a viewer pick.
			ps, err := h.m.PrepareExactVariant(t.Context(), owner, epKey, caps, release)
			if err != nil {
				t.Fatal(err)
			}
			if ps.Resolution.Release.ID != release {
				t.Fatalf("opened %q, want %q", ps.Resolution.Release.ID, release)
			}
			h.m.BindSource(ps.ID, tc.binding)
			h.m.NoteStartPosition(ps.ID, 0)
			h.m.PlaybackProgress(owner.ID, caps.ClientID, epKey, 30*time.Second, "playing")
			if got := rec.count(); got != tc.want {
				t.Fatalf("recorded %d viewer choices, want %d", got, tc.want)
			}
		})
	}
}

func TestViewerVersionChoiceRecordsOnlyAfterRealPlayOnExplicitVersion(t *testing.T) {
	h := newHarness(t, nil, []string{"rel-alt"})
	rec := &recordingChoiceResolver{Resolver: h.resolver}
	h.m.deps.Resolver = rec

	user := &core.User{ID: 42, Username: "viewer"}
	title := h.catalog.titles[movieKey]
	rel := core.Release{ID: "rel-alt", Name: "Movie.2160p.DV.REMUX"}

	makeSession := func(id, prefer string, dur time.Duration) *session {
		s := &session{
			id:         id,
			ident:      identity{userID: user.ID, clientID: "vela", key: movieKey},
			user:       *user,
			title:      title,
			caps:       defaultCaps("vela"),
			prefer:     prefer,
			stopCancel: func() {},
			cur:        &generation{res: &core.Resolution{Release: rel}, info: core.MediaInfo{Duration: dur}},
		}
		h.m.mu.Lock()
		h.m.sessions[id] = s
		h.m.mu.Unlock()
		t.Cleanup(func() {
			h.m.mu.Lock()
			delete(h.m.sessions, id)
			h.m.mu.Unlock()
		})
		return s
	}

	// 1. Auto playback (prefer == "") NEVER records a viewer choice.
	makeSession("s-auto", "", 100*time.Minute)
	h.m.PlaybackProgress(user.ID, "vela", movieKey, 1*time.Minute, "playing")
	h.m.PlaybackProgress(user.ID, "vela", movieKey, 15*time.Minute, "playing")
	if rec.count() != 0 {
		t.Fatalf("auto playback recorded %d choices, want 0", rec.count())
	}

	// 2. Explicit version quick sample (< 5% of 100m = 5m) does NOT record.
	h.m.mu.Lock()
	delete(h.m.sessions, "s-auto")
	h.m.mu.Unlock()
	s := makeSession("s-explicit", "slot:alt0", 100*time.Minute)
	h.m.NoteStartPosition(s.id, 0)
	h.m.PlaybackProgress(user.ID, "vela", movieKey, 2*time.Minute, "playing")
	if rec.count() != 0 {
		t.Fatalf("quick sample recorded %d choices, want 0", rec.count())
	}

	// 3. Bare seek jump (from 2m to 30m in a single tick > maxProgressDelta) does NOT record.
	h.m.PlaybackProgress(user.ID, "vela", movieKey, 30*time.Minute, "playing")
	if rec.count() != 0 {
		t.Fatalf("bare seek jump recorded %d choices, want 0", rec.count())
	}

	// 4. Continued real playback from 30m -> 31m -> 32m -> 33m -> 34m (total played >= 5m) records ONCE!
	for _, pos := range []time.Duration{31 * time.Minute, 32 * time.Minute, 33 * time.Minute, 34 * time.Minute} {
		h.m.PlaybackProgress(user.ID, "vela", movieKey, pos, "playing")
	}
	if rec.count() != 1 {
		t.Fatalf("real play recorded %d choices, want 1", rec.count())
	}
	if rec.records[0].userID != 42 || rec.records[0].key != movieKey || rec.records[0].release.ID != "rel-alt" {
		t.Fatalf("recorded = %+v", rec.records[0])
	}

	// 5. Further ticks do NOT double-record.
	h.m.PlaybackProgress(user.ID, "vela", movieKey, 35*time.Minute, "playing")
	if rec.count() != 1 {
		t.Fatalf("repeated progress recorded %d choices, want 1", rec.count())
	}
}

func TestViewerVersionChoiceFollowsResumeAfterSeconds(t *testing.T) {
	h := newHarness(t, nil, []string{"rel-alt"})
	rec := &recordingChoiceResolver{Resolver: h.resolver}
	h.m.deps.Resolver = rec

	cfg := h.m.config()
	cfg.Server.ResumeAfterSeconds = 30
	h.m.SetConfig(cfg)

	user := &core.User{ID: 43, Username: "viewer"}
	title := h.catalog.titles[movieKey]
	rel := core.Release{ID: "rel-alt", Name: "Movie.1080p"}
	s := &session{
		id:         "s-resume-after",
		ident:      identity{userID: user.ID, clientID: "vela", key: movieKey},
		user:       *user,
		title:      title,
		caps:       defaultCaps("vela"),
		prefer:     "slot:alt0",
		stopCancel: func() {},
		cur:        &generation{res: &core.Resolution{Release: rel}, info: core.MediaInfo{Duration: 100 * time.Minute}},
	}
	h.m.mu.Lock()
	h.m.sessions[s.id] = s
	h.m.mu.Unlock()
	t.Cleanup(func() {
		h.m.mu.Lock()
		delete(h.m.sessions, s.id)
		h.m.mu.Unlock()
	})

	h.m.NoteStartPosition(s.id, 0)
	h.m.PlaybackProgress(user.ID, "vela", movieKey, 20*time.Second, "playing")
	if rec.count() != 0 {
		t.Fatalf("below 30s threshold recorded %d choices, want 0", rec.count())
	}
	// 35s is far below 5% of 100m (5m), yet crosses the configured 30s threshold.
	h.m.PlaybackProgress(user.ID, "vela", movieKey, 35*time.Second, "playing")
	if rec.count() != 1 {
		t.Fatalf("at 35s with ResumeAfterSeconds=30 recorded %d choices, want 1", rec.count())
	}
}

// A pick that fits under the quality ceiling the client declared records the
// title row only; a pick above it, or any pick without a ceiling, is unchanged.
func TestViewerVersionChoiceUnderClientCapIsTitleOnly(t *testing.T) {
	h := newHarness(t, nil, []string{"rel-alt"})
	rec := &recordingChoiceResolver{Resolver: h.resolver}
	h.m.deps.Resolver = rec
	user := &core.User{ID: 42, Username: "viewer"}
	title := h.catalog.titles[movieKey]

	cases := []struct {
		name      string
		cap       core.ClientQualityCap
		rel       core.Release
		wantTitle bool
	}{
		{"720 pick under 720 cap", core.ClientQualityCap{Height: 720}, core.Release{ID: "r720", Info: core.ReleaseInfo{Height: 720}}, true},
		{"1080 pick above 720 cap", core.ClientQualityCap{Height: 720}, core.Release{ID: "r1080", Info: core.ReleaseInfo{Height: 1080}}, false},
		{"1080 pick without cap", core.ClientQualityCap{}, core.Release{ID: "r1080b", Info: core.ReleaseInfo{Height: 1080}}, false},
		{"unknown height under a cap", core.ClientQualityCap{Height: 720}, core.Release{ID: "rx"}, true},
		{"bitrate cap only, small file", core.ClientQualityCap{BitrateKbps: 2000}, core.Release{ID: "rb1", Size: 400 << 20, Info: core.ReleaseInfo{Height: 1080}}, true},
		{"bitrate cap only, big file", core.ClientQualityCap{BitrateKbps: 2000}, core.Release{ID: "rb2", Size: 20 << 30, Info: core.ReleaseInfo{Height: 1080}}, false},
	}
	for i, tc := range cases {
		id := "s-cap-" + string(rune('a'+i))
		s := &session{
			id:         id,
			ident:      identity{userID: user.ID, clientID: "plezy", key: movieKey},
			user:       *user,
			title:      title,
			caps:       defaultCaps("plezy"),
			prefer:     "slot:alt0",
			clientCap:  tc.cap,
			stopCancel: func() {},
			cur:        &generation{res: &core.Resolution{Release: tc.rel}, info: core.MediaInfo{Duration: 100 * time.Minute}},
		}
		h.m.mu.Lock()
		h.m.sessions[id] = s
		h.m.mu.Unlock()
		before := rec.count()
		h.m.NoteStartPosition(id, 0)
		for m := 1; m <= 6; m++ {
			h.m.PlaybackProgress(user.ID, "plezy", movieKey, time.Duration(m)*time.Minute, "playing")
		}
		if rec.count() != before+1 {
			t.Fatalf("%s: recorded %d choices, want 1", tc.name, rec.count()-before)
		}
		if got := rec.records[before].titleOnly; got != tc.wantTitle {
			t.Fatalf("%s: titleOnly = %v, want %v", tc.name, got, tc.wantTitle)
		}
		h.m.mu.Lock()
		delete(h.m.sessions, id)
		h.m.mu.Unlock()
	}
}
