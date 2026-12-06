package resolver

import (
	"context"
	"slices"
	"testing"

	"github.com/braedonsaunders/ether/internal/core"
)

// Replay of the live capped Plezy resolve (history 50851, HxH E20): profile
// "Anime 1080p" (floor and ceiling 1080, below-floor copies allowed as
// fallback), candidates 1080p sam BD, an untagged 1080p, 720p ANiHLS and
// 720p-Hi10p CTR, request caps as the Plex layer sends them for a Plezy
// 720 slider (device ceiling 1080, declared height 720).
func TestDeclaredCapReplayLiveE20(t *testing.T) {
	ctx := context.Background()
	rel := func(id, name string, height int, size int64, codec string) core.Release {
		return core.Release{ID: id, Indexer: "idx", Protocol: core.ProtocolUsenet, Size: size, Name: name,
			Info: core.ReleaseInfo{Title: "Severance", Seasons: []int{1}, Episodes: []int{2}, Height: height, Source: core.SourceBluRay, VideoCodec: codec, AudioCodec: "aac"}}
	}
	releases := []core.Release{
		rel("sam1080", "Severance.S01E02.1080p.BluRay.x265-sam", 1080, 2582<<20, "hevc"),
		rel("dub1080", "Severance.S01E02.1080p.BluRay.x264-GRP", 1080, 700<<20, "h264"),
		rel("ani720", "Severance.S01E02.720p.BluRay.x264-ANiHLS", 720, 1062<<20, "h264"),
		rel("ctr720", "Severance.S01E02.720p-Hi10p.BluRay.x264-CTR", 720, 358<<20, "h264"),
	}
	releases[0].Info.Languages = []string{"japanese", "english"}
	for _, c := range []struct {
		name      string
		preferred int
		explicit  bool
		dub720    bool // the 720p copies declare English audio only
		want      string
	}{
		{"uncapped", 0, false, false, "sam1080"},
		{"declared 720", 720, true, false, "720"},
		{"declared 720, 720p copies known dub-only", 720, true, true, "sam1080"},
		{"preferred 720 without a declared cap", 720, false, false, "sam1080"},
	} {
		t.Run(c.name, func(t *testing.T) {
			releases := slices.Clone(releases)
			if c.dub720 {
				for i := range releases {
					if releases[i].Info.Height == 720 {
						releases[i].Info.Languages = []string{"english"}
					}
				}
			}
			cfg := testCfg()
			cfg.Quality.Profiles = append(cfg.Quality.Profiles, core.QualityProfile{Name: "Anime 1080p", MinHeight: 1080, MaxHeight: 1080, FallbackBelowMin: true, Language: core.ProfileLanguageOriginal})
			cfg.Quality.Default, cfg.Quality.DefaultAway = "Anime 1080p", "Anime 1080p"
			cfg.Quality.Rules = nil
			svc := New(&episodeChoiceIndexer{byEpisode: map[int][]core.Release{2: releases}}, fakeHealth{}, openTestDB(t), cfg, Options{})
			defer svc.Close()
			caps := core.ClientCaps{Protocol: "plex", Product: "Plezy", Platform: "Android", Device: "SM-S928B", MaxHeight: 1080, PreferredSourceHeight: c.preferred, ExplicitMaxHeight: c.explicit,
				VideoCodecs: []string{"h264", "hevc"}, AudioCodecs: []string{"aac", "ac3", "eac3"}}
			title := testEpisodeTitle(95396, 1, 2)
			title.Language = "japanese"
			res, err := svc.Resolve(ctx, core.ResolveRequest{Title: title, User: &core.User{ID: 7, PreferOriginal: true}, Client: caps})
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("RESULT preferred=%d pick=%s fallback=%d", c.preferred, res.Release.ID, 0)
			if c.want == "720" {
				if res.Release.Info.Height != 720 {
					t.Fatalf("declared 720 picked %s (%dp), want a 720p copy", res.Release.ID, res.Release.Info.Height)
				}
			} else if res.Release.ID != c.want {
				t.Fatalf("picked %s want %s", res.Release.ID, c.want)
			}
		})
	}
}
