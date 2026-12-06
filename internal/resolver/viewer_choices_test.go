package resolver

import (
	"context"
	"strings"
	"testing"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/store"
)

type positiveHashCache struct{}

func (positiveHashCache) KnownCached(string) bool { return true }

func TestVersionCacheLabelKeepsOrdinaryHashHits(t *testing.T) {
	svc := New(&fakeIndexer{}, fakeHealth{}, nil, testCfg(), Options{})
	defer svc.Close()
	svc.SetSourceSignals(positiveHashCache{})
	key := matrixTitle().Key
	rel := core.Release{ID: "m", InfoHash: strings.Repeat("a", 40), Protocol: core.ProtocolTorrent, Name: "Matrix.1999.1080p.BluRay.REMUX.mkv"}
	if got, _ := svc.classifyVariantAvailability(t.Context(), key, rel, false, true); got != core.VersionCached {
		t.Fatalf("ordinary hash hit = %s, want cached", got)
	}
	rel.TorrentFiles = []core.ReleaseFile{{Path: "Matrix.mkv"}, {Path: "Matrix.srt"}, {Path: "Sample/clip.mkv"}}
	if got, _ := svc.classifyVariantAvailability(t.Context(), key, rel, false, true); got != core.VersionCached {
		t.Fatalf("video with a subtitle sidecar = %s, want cached", got)
	}
	rel.TorrentFiles[1].Path = "Another.Movie.mkv"
	if got, _ := svc.classifyVariantAvailability(t.Context(), key, rel, false, true); got != core.VersionFetch {
		t.Fatalf("multi-title pack hash hit = %s, want fetch", got)
	}
	rel.TorrentFiles = nil
	rel.Name = "Matrix.1999.4K.UHD.COMPLETE.BLURAY"
	if got, _ := svc.classifyVariantAvailability(t.Context(), key, rel, false, true); got != core.VersionFetch {
		t.Fatalf("disc hash hit = %s, want fetch", got)
	}
}

func testEpisodeTitle(tmdb int64, season, ep int) *core.Title {
	return &core.Title{
		Key:       core.EpisodeKey(tmdb, season, ep),
		ShowKey:   core.ShowKey(tmdb),
		Type:      core.TypeEpisode,
		Title:     "Episode",
		ShowTitle: "Severance",
		Year:      2022,
		Season:    season,
		Episode:   ep,
		IDs:       core.IDs{TMDB: tmdb},
	}
}

func testViewerChoiceReleases() []core.Release {
	return []core.Release{
		{
			ID: "rel-4k-dv-remux", Indexer: "idx", Protocol: core.ProtocolUsenet, Size: 58 << 30,
			Name: "The.Signal.1999.2160p.UHD.BluRay.REMUX.DV.HEVC.TrueHD.7.1.Atmos-GRP1",
			Info: core.ReleaseInfo{
				Title: "The Signal", Year: 1999, Height: 2160, Source: core.SourceRemux,
				VideoCodec: "hevc", DolbyVision: true, HDR10: true, AudioCodec: "truehd",
				Atmos: true, Channels: "7.1", Group: "GRP1",
			},
		},
		{
			ID: "rel-1080p-remux", Indexer: "idx", Protocol: core.ProtocolUsenet, Size: 28 << 30,
			Name: "The.Signal.1999.1080p.BluRay.REMUX.AVC.DTS-HD.MA.5.1-GRP2",
			Info: core.ReleaseInfo{
				Title: "The Signal", Year: 1999, Height: 1080, Source: core.SourceRemux,
				VideoCodec: "h264", AudioCodec: "dtshd", Channels: "5.1", Group: "GRP2",
			},
		},
		{
			ID: "rel-1080p-webdl", Indexer: "idx", Protocol: core.ProtocolUsenet, Size: 7 << 30,
			Name: "The.Signal.1999.1080p.WEB-DL.DDP5.1.Atmos.H.264-GRP3",
			Info: core.ReleaseInfo{
				Title: "The Signal", Year: 1999, Height: 1080, Source: core.SourceWEBDL,
				VideoCodec: "h264", AudioCodec: "eac3", Atmos: true, Channels: "5.1", Group: "GRP3",
			},
		},
	}
}

type episodeChoiceIndexer struct {
	byEpisode map[int][]core.Release
}

func (f *episodeChoiceIndexer) Name() string { return "ep-fake" }
func (f *episodeChoiceIndexer) Search(_ context.Context, req core.SearchRequest) ([]core.Release, error) {
	return append([]core.Release(nil), f.byEpisode[req.Episode]...), nil
}
func (f *episodeChoiceIndexer) FetchNZB(_ context.Context, r core.Release) ([]byte, error) {
	return []byte("nzb:" + r.ID), nil
}

func TestViewerChoicePrecedenceSafetyAndClear(t *testing.T) {
	ctx := context.Background()
	db := store.OpenTest(t)
	cfg := testCfg()
	cfg.Resolver.SameQualityAlternatives = 2
	cfg.Resolver.OfferHigherVersions = true
	releases := testViewerChoiceReleases()
	idx := &fakeIndexer{releases: releases}
	svc := New(idx, fakeHealth{}, db, cfg, Options{})
	defer svc.Close()

	viewer1 := &core.User{ID: 1, Username: "alice"}
	viewer2 := &core.User{ID: 2, Username: "bob"}
	title := matrixTitle()

	// Owner pins rel-1080p-webdl.
	if _, err := svc.Pin(ctx, title.Key, title.Title, releases[2], ""); err != nil {
		t.Fatalf("pin: %v", err)
	}
	req1 := core.ResolveRequest{Title: title, User: viewer1, Client: appleTVCaps()}
	res, err := svc.Resolve(ctx, req1)
	if err != nil || res.Release.ID != "rel-1080p-webdl" {
		t.Fatalf("owner pin resolve = %+v, err=%v; want rel-1080p-webdl", res, err)
	}

	// Viewer 1 remembers rel-1080p-remux -> overrides owner pin for Viewer 1 only.
	if err := svc.RecordViewerChoice(ctx, viewer1.ID, title, "slot:alt1", releases[1], nil); err != nil {
		t.Fatalf("record viewer choice: %v", err)
	}
	res1, err := svc.Resolve(ctx, req1)
	if err != nil || res1.Release.ID != "rel-1080p-remux" {
		t.Fatalf("viewer 1 resolve = %+v, err=%v; want rel-1080p-remux", res1, err)
	}
	// Viewer 2 still sees the owner pin.
	req2 := core.ResolveRequest{Title: title, User: viewer2, Client: appleTVCaps()}
	res2, err := svc.Resolve(ctx, req2)
	if err != nil || res2.Release.ID != "rel-1080p-webdl" {
		t.Fatalf("viewer 2 resolve = %+v, err=%v; want rel-1080p-webdl", res2, err)
	}

	// VersionSlots projects Remembered on Auto and Pinned on the owner pin's slot,
	// plus Availability classification (local cache -> instant).
	svc.SetLocalCacheLookup(func(id string) bool { return id == "rel-1080p-remux" })
	slots, err := svc.VersionSlots(ctx, req1, core.MaxVariants, true)
	if err != nil || len(slots) == 0 {
		t.Fatalf("VersionSlots: %v (len=%d)", err, len(slots))
	}
	if !slots[0].Auto || !slots[0].Remembered || slots[0].Release.ID != "rel-1080p-remux" {
		t.Fatalf("Auto slot = %+v; want Remembered=true, Release=rel-1080p-remux", slots[0])
	}
	if slots[0].Availability != core.VersionInstant {
		t.Fatalf("Auto slot availability = %q, want instant", slots[0].Availability)
	}
	foundPinned := false
	for _, s := range slots {
		if s.Release.ID == "rel-1080p-webdl" && s.Pinned {
			foundPinned = true
		}
	}
	if !foundPinned {
		t.Fatalf("owner-pinned release did not carry Pinned=true in slots: %+v", slots)
	}

	// Safety gate: if Viewer 1's remembered release is excluded/bad, fall back silently to owner pin!
	reqExcluded := req1
	reqExcluded.Exclude = []string{"rel-1080p-remux"}
	resFallback, err := svc.Resolve(ctx, reqExcluded)
	if err != nil || resFallback.Release.ID != "rel-1080p-webdl" {
		t.Fatalf("excluded remembered choice = %+v, err=%v; want silent fallback to owner pin rel-1080p-webdl", resFallback, err)
	}

	// Persistence across service restart: reopen resolver against the same DB.
	svc2 := New(idx, fakeHealth{}, db, cfg, Options{})
	defer svc2.Close()
	summary, err := svc2.ViewerChoiceSummary(ctx, viewer1, title)
	if err != nil || summary == nil || summary.Scope != "title" || summary.Label == "" {
		t.Fatalf("restarted ViewerChoiceSummary = %+v, err=%v", summary, err)
	}

	// Clear choice restores owner pin.
	cleared, err := svc2.ClearViewerChoice(ctx, viewer1.ID, title, "all")
	if err != nil || !cleared {
		t.Fatalf("ClearViewerChoice = %v, %v; want true, nil", cleared, err)
	}
	resAfterClear, err := svc2.Resolve(ctx, req1)
	if err != nil || resAfterClear.Release.ID != "rel-1080p-webdl" {
		t.Fatalf("resolve after clear = %+v, err=%v; want owner pin rel-1080p-webdl", resAfterClear, err)
	}
}

func TestViewerChoiceEpisodeShowProfileAndSilentFallback(t *testing.T) {
	ctx := context.Background()
	db := store.OpenTest(t)
	cfg := testCfg()
	cfg.Resolver.OfferHigherVersions = true

	ep1 := testEpisodeTitle(95396, 1, 1)
	ep2 := testEpisodeTitle(95396, 1, 2)
	ep3 := testEpisodeTitle(95396, 1, 3)

	ep2Releases := []core.Release{
		{
			ID: "ep2-4k-dv-webdl", Indexer: "idx", Protocol: core.ProtocolUsenet, Size: 9 << 30,
			Name: "Severance.S01E02.2160p.ATVP.WEB-DL.DDP5.1.Atmos.DV.HEVC-GRP",
			Info: core.ReleaseInfo{
				Title: "Severance", Seasons: []int{1}, Episodes: []int{2}, Height: 2160,
				Source: core.SourceWEBDL, VideoCodec: "hevc", DolbyVision: true, AudioCodec: "eac3", Atmos: true,
			},
		},
		{
			ID: "ep2-1080p-remux", Indexer: "idx", Protocol: core.ProtocolUsenet, Size: 14 << 30,
			Name: "Severance.S01E02.1080p.BluRay.REMUX.AVC.DTS-HD.MA.5.1-GRP",
			Info: core.ReleaseInfo{
				Title: "Severance", Seasons: []int{1}, Episodes: []int{2}, Height: 1080,
				Source: core.SourceRemux, VideoCodec: "h264", AudioCodec: "dtshd",
			},
		},
	}
	ep3Releases := []core.Release{
		{
			ID: "ep3-720p-webdl", Indexer: "idx", Protocol: core.ProtocolUsenet, Size: 2 << 30,
			Name: "Severance.S01E03.720p.WEB-DL.H.264-GRP",
			Info: core.ReleaseInfo{
				Title: "Severance", Seasons: []int{1}, Episodes: []int{3}, Height: 720,
				Source: core.SourceWEBDL, VideoCodec: "h264", AudioCodec: "aac",
			},
		},
	}

	idx := &episodeChoiceIndexer{byEpisode: map[int][]core.Release{2: ep2Releases, 3: ep3Releases}}
	svc := New(idx, fakeHealth{}, db, cfg, Options{})
	defer svc.Close()

	viewer := &core.User{ID: 7, Username: "mark"}
	ep1Picked := core.Release{
		ID: "ep1-1080p-remux", Indexer: "idx", Protocol: core.ProtocolUsenet, Size: 13 << 30,
		Name: "Severance.S01E01.1080p.BluRay.REMUX.AVC.DTS-HD.MA.5.1-GRP",
		Info: core.ReleaseInfo{
			Title: "Severance", Seasons: []int{1}, Episodes: []int{1}, Height: 1080,
			Source: core.SourceRemux, VideoCodec: "h264", AudioCodec: "dtshd",
		},
	}

	// Recording ep1 records both title choice (ep1) and show profile ("1080p Remux").
	if err := svc.RecordViewerChoice(ctx, viewer.ID, ep1, "slot:alt1", ep1Picked, nil); err != nil {
		t.Fatalf("record ep1: %v", err)
	}
	// Episode 2 should automatically resolve to its matching 1080p Remux slot instead of 4K DV WEB-DL!
	resEp2, err := svc.Resolve(ctx, core.ResolveRequest{Title: ep2, User: viewer, Client: appleTVCaps()})
	if err != nil || resEp2.Release.ID != "ep2-1080p-remux" {
		t.Fatalf("ep2 resolve = %+v, err=%v; want ep2-1080p-remux via show profile", resEp2, err)
	}
	summaryEp2, err := svc.ViewerChoiceSummary(ctx, viewer, ep2)
	if err != nil || summaryEp2 == nil || summaryEp2.Scope != "show" || summaryEp2.Label != "1080p Remux" {
		t.Fatalf("ep2 summary = %+v, err=%v; want scope=show label='1080p Remux'", summaryEp2, err)
	}
	// Episode 3 has only 720p WEB-DL (no match for 1080p Remux) -> silent fallback!
	resEp3, err := svc.Resolve(ctx, core.ResolveRequest{Title: ep3, User: viewer, Client: appleTVCaps()})
	if err != nil || resEp3.Release.ID != "ep3-720p-webdl" {
		t.Fatalf("ep3 resolve = %+v, err=%v; want silent fallback to ep3-720p-webdl", resEp3, err)
	}

	// The default clear scope on the show key removes the show preference.
	cleared, err := svc.ClearViewerChoice(ctx, viewer.ID, &core.Title{Key: core.ShowKey(95396), Type: core.TypeShow}, "")
	if err != nil || !cleared {
		t.Fatalf("clear show choice: %v, %v", cleared, err)
	}
	if s, err := svc.ViewerChoiceSummary(ctx, viewer, ep2); err != nil || s != nil {
		t.Fatalf("expected cleared show choice on ep2, got %+v, err=%v", s, err)
	}
}

// A capped session's pick keeps its title row but never seeds the show row, so
// a later episode of the show is not narrowed to the capped quality.
func TestRecordViewerChoiceTitleOnlySkipsShowRow(t *testing.T) {
	svc := New(&fakeIndexer{}, fakeHealth{}, openTestDB(t), testCfg(), Options{})
	defer svc.Close()
	ep1, ep2 := testEpisodeTitle(46298, 1, 10), testEpisodeTitle(46298, 1, 11)
	rel := core.Release{ID: "ep10-720p", Name: "Show.S01E10.720p.BluRay.x264-GRP",
		Info: core.ReleaseInfo{Title: "Show", Seasons: []int{1}, Episodes: []int{10}, Height: 720, Source: core.SourceBluRay}}

	if err := svc.RecordViewerChoice(core.WithViewerChoiceTitleOnly(t.Context()), 7, ep1, "slot:alt1", rel, nil); err != nil {
		t.Fatal(err)
	}
	if vc, ok := svc.ViewerChoiceFor(7, ep1.Key); !ok || vc.Scope != "title" || vc.Release.ID != rel.ID {
		t.Fatalf("title row = %+v ok=%v", vc, ok)
	}
	req := core.ResolveRequest{Title: ep2, User: &core.User{ID: 7}, Client: appleTVCaps()}
	if vc := svc.viewerShowChoiceForResolve(req); vc != nil {
		t.Fatalf("title-only record seeded a show choice: %+v", vc)
	}

	// Without the flag the same pick still writes title + show (unchanged).
	if err := svc.RecordViewerChoice(t.Context(), 7, ep1, "slot:alt1", rel, nil); err != nil {
		t.Fatal(err)
	}
	if vc := svc.viewerShowChoiceForResolve(req); vc == nil || vc.Profile.Height != 720 {
		t.Fatalf("plain record show choice = %+v", vc)
	}
}

// A show row recorded by an uncapped play must not override a height cap the
// client now declares: the capped request prefers a copy at that height when
// one exists, else keeps the saved series version.
func TestShowChoiceYieldsToDeclaredHeightCap(t *testing.T) {
	ctx := context.Background()
	svc := New(&episodeChoiceIndexer{byEpisode: map[int][]core.Release{
		2: {
			{ID: "ep2-1080p", Indexer: "idx", Protocol: core.ProtocolUsenet, Size: 6 << 30, Name: "Severance.S01E02.1080p.BluRay.x264-GRP",
				Info: core.ReleaseInfo{Title: "Severance", Seasons: []int{1}, Episodes: []int{2}, Height: 1080, Source: core.SourceBluRay, VideoCodec: "h264", AudioCodec: "aac"}},
			{ID: "ep2-720p", Indexer: "idx", Protocol: core.ProtocolUsenet, Size: 2 << 30, Name: "Severance.S01E02.720p.BluRay.x264-GRP",
				Info: core.ReleaseInfo{Title: "Severance", Seasons: []int{1}, Episodes: []int{2}, Height: 720, Source: core.SourceBluRay, VideoCodec: "h264", AudioCodec: "aac"}},
		},
		3: {
			{ID: "ep3-1080p", Indexer: "idx", Protocol: core.ProtocolUsenet, Size: 6 << 30, Name: "Severance.S01E03.1080p.BluRay.x264-GRP",
				Info: core.ReleaseInfo{Title: "Severance", Seasons: []int{1}, Episodes: []int{3}, Height: 1080, Source: core.SourceBluRay, VideoCodec: "h264", AudioCodec: "aac"}},
		},
	}}, fakeHealth{}, openTestDB(t), testCfg(), Options{})
	defer svc.Close()
	viewer := &core.User{ID: 7}
	picked := core.Release{ID: "ep1-1080p", Name: "Severance.S01E01.1080p.BluRay.x264-GRP",
		Info: core.ReleaseInfo{Title: "Severance", Seasons: []int{1}, Episodes: []int{1}, Height: 1080, Source: core.SourceBluRay}}
	if err := svc.RecordViewerChoice(ctx, viewer.ID, testEpisodeTitle(95396, 1, 1), "slot:alt1", picked, nil); err != nil {
		t.Fatal(err)
	}
	capped := func(ep int, preferred int) string {
		caps := appleTVCaps()
		caps.PreferredSourceHeight = preferred
		res, err := svc.Resolve(ctx, core.ResolveRequest{Title: testEpisodeTitle(95396, 1, ep), User: viewer, Client: caps})
		if err != nil {
			t.Fatalf("ep%d preferred %d: %v", ep, preferred, err)
		}
		return res.Release.ID
	}
	if got := capped(2, 0); got != "ep2-1080p" {
		t.Fatalf("no cap = %s, want the saved series version ep2-1080p", got)
	}
	if got := capped(2, 720); got != "ep2-720p" {
		t.Fatalf("720 cap = %s, want ep2-720p", got)
	}
	if got := capped(3, 720); got != "ep3-1080p" {
		t.Fatalf("720 cap without a 720p copy = %s, want ep3-1080p", got)
	}
}
