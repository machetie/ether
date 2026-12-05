package adapters

import (
	"context"
	"testing"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/kindstream"
	"github.com/braedonsaunders/ether/internal/pluginitems"
	"github.com/braedonsaunders/ether/internal/store"
)

type savedWinnerNZBStub struct{}

func (savedWinnerNZBStub) PluginReleaseIndexer(context.Context, core.Release) (string, string) {
	return "", ""
}
func (savedWinnerNZBStub) PluginReleaseReferences(context.Context, []core.Release) ([]string, []string) {
	return nil, nil
}
func (savedWinnerNZBStub) PluginFolderFileReferences(context.Context, string, []string) []string {
	return nil
}
func (savedWinnerNZBStub) ResolvePluginFolderFile(context.Context, string, string) (string, error) {
	return "", core.ErrNotAvailable
}
func (savedWinnerNZBStub) RequestPluginNZB(context.Context, string, core.Release) ([]byte, string, error) {
	return nil, "", core.ErrNotAvailable
}
func (savedWinnerNZBStub) PluginLegacyReferences(context.Context, []core.Release) []string {
	return nil
}
func (savedWinnerNZBStub) ResolvePluginTorrent(context.Context, core.Release) (core.Release, error) {
	return core.Release{}, core.ErrNotAvailable
}

// reopenableSavedWinner is the rule open step 1 admits the saved winner by,
// and AwaitKindSource skips its resolve on it.
func TestReopenableSavedWinnerRule(t *testing.T) {
	ctx := t.Context()
	db := store.OpenTest(t)
	items, err := pluginitems.New(ctx, db, pluginitems.Options{})
	if err != nil {
		t.Fatal(err)
	}
	r := NewKindResolver(KindResolverDeps{Items: items, PluginNZBs: savedWinnerNZBStub{}})
	t.Cleanup(r.Close)

	nzb := core.PlayableSource{ID: "nzb", Pattern: kindstream.PatternRelease, MIME: "audio/flac",
		Release: &core.ReleaseHint{NZBURL: "https://idx.example/a.nzb"}}
	direct := core.PlayableSource{ID: "d", Pattern: kindstream.PatternDirect, URL: "https://m.example/a.flac"}
	expire := func(s core.PlayableSource) core.PlayableSource { s.ExpiresAt = 1; return s }

	cases := []struct {
		name string
		save *core.PlayableSource
		want bool
	}{
		{"none", nil, false},
		{"fresh direct", &direct, true},
		{"fresh usenet", &nzb, true},
		{"expired usenet release is vault-reusable (W415)", ptr(expire(nzb)), true},
		{"expired direct is not reusable", ptr(expire(direct)), false},
	}
	for i, tc := range cases {
		item := core.KindItem{Ref: core.NewItemRef("plugin.one", "music", string(rune('a'+i)))}
		if tc.save != nil {
			if err := items.SavePartResolution(ctx, item.Ref, nil, *tc.save); err != nil {
				t.Fatal(err)
			}
		}
		if _, got := r.reopenableSavedWinner(ctx, item, nil); got != tc.want {
			t.Errorf("%s: reopenable = %v, want %v", tc.name, got, tc.want)
		}
	}

	// A usenet release that failed in playback is not reopened, fresh or expired.
	for _, src := range []core.PlayableSource{nzb, expire(nzb)} {
		item := core.KindItem{Ref: core.NewItemRef("plugin.one", "music", "failed")}
		if err := items.SavePartResolution(ctx, item.Ref, nil, src); err != nil {
			t.Fatal(err)
		}
		key := candidateNZBKey(core.SourceCandidate{NZBURL: src.Release.NZBURL})
		r.verdicts().RecordPlaybackFailure(r.now(), scopedUsenetKey(key, usenetFileSelector(nil, "")), "", "", "article missing", true)
		if _, got := r.reopenableSavedWinner(ctx, item, nil); got {
			t.Errorf("playback-failed usenet winner (expiresAt=%d) must not be reopenable", src.ExpiresAt)
		}
	}
}

func ptr[T any](v T) *T { return &v }

// An expired provisional winner is not reopened from the vault, so one resolve
// lets the plugin offer the better copy; a non-provisional one still is.
func TestSavedWinnerExpiredProvisionalNotReopened(t *testing.T) {
	ctx := t.Context()
	db := store.OpenTest(t)
	items, err := pluginitems.New(ctx, db, pluginitems.Options{})
	if err != nil {
		t.Fatal(err)
	}
	r := NewKindResolver(KindResolverDeps{Items: items, PluginNZBs: savedWinnerNZBStub{}})
	t.Cleanup(r.Close)

	nzb := core.PlayableSource{ID: "nzb", Pattern: kindstream.PatternRelease, MIME: "audio/mpeg",
		Release: &core.ReleaseHint{NZBURL: "https://idx.example/a.nzb"}}
	prov := nzb
	prov.Provisional = true
	cases := []struct {
		name    string
		src     core.PlayableSource
		expires int64
		want    bool
	}{
		{"expired non-provisional", nzb, 1, true},
		{"expired provisional", prov, 1, false},
		{"fresh provisional is still reopened", prov, 0, true},
		{"fresh non-provisional", nzb, 0, true},
	}
	for i, tc := range cases {
		item := core.KindItem{Ref: core.NewItemRef("plugin.one", "music", string(rune('a'+i)))}
		src := tc.src
		src.ExpiresAt = tc.expires
		if err := items.SavePartResolution(ctx, item.Ref, nil, src); err != nil {
			t.Fatal(err)
		}
		got, ok, expired, err := r.savedWinnerForOpen(ctx, item, nil)
		if err != nil {
			t.Fatal(err)
		}
		if ok != tc.want || expired != (tc.expires != 0) {
			t.Errorf("%s: ok=%v expired=%v, want ok=%v expired=%v", tc.name, ok, expired, tc.want, tc.expires != 0)
		}
		if tc.want && got.Provisional != src.Provisional {
			t.Errorf("%s: provisional = %v, want %v", tc.name, got.Provisional, src.Provisional)
		}
	}
}
