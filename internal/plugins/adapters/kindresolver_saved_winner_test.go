package adapters_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/plugins"
	"github.com/braedonsaunders/ether/internal/plugins/adapters"
)

// savedWinnerEnv is one plugin track whose /resolve answers a single fresh
// range source, with a counter of the resolve calls and a media server that
// answers 404 for /dead.flac.
type savedWinnerEnv struct {
	h       *kindTestHarness
	kr      *adapters.KindResolver
	viewer  *core.Viewer
	item    core.KindItem
	resolve *atomic.Int32
}

func newSavedWinnerEnv(t *testing.T, deps func(*adapters.KindResolverDeps)) *savedWinnerEnv {
	t.Helper()
	mediaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/dead.flac" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "audio/flac")
		http.ServeContent(w, r, "t.flac", time.Unix(1_700_000_000, 0), bytes.NewReader([]byte("audio:"+r.URL.Path)))
	}))
	t.Cleanup(mediaSrv.Close)
	httpClient := &http.Client{Transport: hostRewriteTransport{target: mediaSrv.URL, base: mediaSrv.Client().Transport}}
	h := newKindTestHarness(t, 0, httpClient)
	ctx := context.Background()
	calls := &atomic.Int32{}
	h.rt.callContext = func(_ context.Context, req plugins.Request) (plugins.Response, error) {
		switch req.Path {
		case "/ether/health":
			return plugins.Response{Status: 200, Body: json.RawMessage(`{"status":"ok"}`)}, nil
		case "/ether/v1/kinds/recordings/resolve":
			calls.Add(1)
			return plugins.Response{Status: 200, Body: json.RawMessage(
				`{"sources":[{"id":"fresh","pattern":"range","mime":"audio/flac","url":"https://media.example/fresh.flac"}]}`)}, nil
		default:
			return plugins.Response{Status: 200, Body: json.RawMessage(`{"items":[]}`)}, nil
		}
	}
	const pluginID = "community.example.saved"
	decl := recordingsKindDecl(true)
	decl["sync"] = map[string]any{"mode": "push"}
	installStudioManifest(t, h.mgr, map[string]any{
		"id": pluginID, "version": "1.0.0", "name": "Saved",
		"ether": map[string]any{
			"protocol":     1,
			"kind":         "content",
			"summary":      "Saved winner resolver",
			"runtime":      map[string]any{"kind": "hosted", "entry": "dist/plugin.js"},
			"capabilities": []string{"catalog_provider", "kind_resolver"},
			"permissions":  map[string]any{"network": []string{"media.example"}},
			"strings":      map[string]any{"en": "i18n/en.json"},
			"contributes":  map[string]any{"mediaKinds": []map[string]any{decl}},
		},
	}, map[string][]byte{"i18n/en.json": []byte(`{"lib_name":"Saved"}`)})
	if _, err := h.mgr.HostFor(pluginID).KindUpsert(ctx, "recordings", []core.KindItem{
		{ID: "alb", Level: "album", Title: "Album"},
		{ID: "t1", Level: "track", ParentID: "alb", Index: 1, Title: "Track", Playable: true},
	}); err != nil {
		t.Fatalf("KindUpsert: %v", err)
	}
	d := adapters.KindResolverDeps{
		Manager: h.mgr, Libraries: h.libs, Items: h.items, Blobs: h.blobs, Catalog: h.catalog,
		HTTP: httpClient, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	if deps != nil {
		deps(&d)
	}
	kr := adapters.NewKindResolver(d)
	t.Cleanup(kr.Close)
	item, _, err := h.items.GetByExternal(ctx, pluginID, "recordings", "t1")
	if err != nil {
		t.Fatal(err)
	}
	return &savedWinnerEnv{h: h, kr: kr, viewer: &core.Viewer{ID: 1, IsOwner: true}, item: item, resolve: calls}
}

func (e *savedWinnerEnv) save(t *testing.T, src core.PlayableSource) {
	t.Helper()
	if err := e.h.items.SavePartResolution(context.Background(), e.item.Ref, nil, src); err != nil {
		t.Fatal(err)
	}
}

// play is the Plex part path: await, then open with the prepared context.
func (e *savedWinnerEnv) play(t *testing.T) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	prepared, err := e.kr.AwaitKindSource(ctx, e.viewer, e.item.Key, nil)
	if err != nil {
		t.Fatalf("AwaitKindSource: %v", err)
	}
	media, err := e.kr.OpenKind(prepared, e.viewer, e.item.Key, nil)
	if err != nil {
		t.Fatalf("OpenKind: %v", err)
	}
	defer media.Closer.Close()
	b, err := io.ReadAll(io.NewSectionReader(media.ReaderAt, 0, media.Size))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func (e *savedWinnerEnv) savedID(t *testing.T) string {
	t.Helper()
	src, ok, _, err := e.h.items.GetPartResolutionForOpen(context.Background(), e.item.Ref, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		return ""
	}
	return src.ID
}

func rangeSource(id, path string) core.PlayableSource {
	return core.PlayableSource{ID: id, Pattern: "range", MIME: "audio/flac", URL: "https://media.example" + path}
}

func TestAwaitKindSourceSkipsResolveForSavedWinner(t *testing.T) {
	e := newSavedWinnerEnv(t, nil)
	e.save(t, rangeSource("saved", "/saved.flac"))
	if got := e.play(t); got != "audio:/saved.flac" {
		t.Fatalf("played %q, want the saved winner", got)
	}
	if n := e.resolve.Load(); n != 0 {
		t.Fatalf("plugin resolve calls = %d, want 0", n)
	}
}

func TestAwaitKindSourceResolvesWhenSavedWinnerExpired(t *testing.T) {
	e := newSavedWinnerEnv(t, nil)
	src := rangeSource("saved", "/saved.flac")
	src.ExpiresAt = 1
	e.save(t, src)
	if got := e.play(t); got != "audio:/fresh.flac" {
		t.Fatalf("played %q, want the fresh source after expiry", got)
	}
}

func TestAwaitKindSourceResolvesWhenSavedWinnerBacksOff(t *testing.T) {
	e := newSavedWinnerEnv(t, func(d *adapters.KindResolverDeps) { d.UsenetServing = func() bool { return false } })
	e.save(t, core.PlayableSource{ID: "nzb", Pattern: "nzb", MIME: "audio/flac",
		URL: "https://idx.example/a.nzb"})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := e.kr.AwaitKindSource(ctx, e.viewer, e.item.Key, nil); err != nil {
		t.Fatalf("AwaitKindSource: %v", err)
	}
	if n := e.resolve.Load(); n == 0 {
		t.Fatal("backing-off winner: the plugin was not asked")
	}
}

func TestSavedWinnerOpenFailureFallsBackToFreshResolve(t *testing.T) {
	e := newSavedWinnerEnv(t, nil)
	e.save(t, rangeSource("dead", "/dead.flac"))
	if got := e.play(t); got != "audio:/fresh.flac" {
		t.Fatalf("played %q, want the fresh source after the saved one failed", got)
	}
	if n := e.resolve.Load(); n == 0 {
		t.Fatal("failed winner: the plugin was not asked")
	}
	if id := e.savedID(t); id != "fresh" {
		t.Fatalf("saved winner = %q, want fresh", id)
	}
}

func TestAwaitKindSourceResolvesWithoutSavedWinner(t *testing.T) {
	e := newSavedWinnerEnv(t, nil)
	if got := e.play(t); got != "audio:/fresh.flac" {
		t.Fatalf("played %q, want the fresh source", got)
	}
}

// S4: an expired winner that cannot be reused is not revived by the resolve
// that ran when the plugin's answer no longer offers it.
func TestResolveDropsExpiredWinnerTheAnswerOmits(t *testing.T) {
	e := newSavedWinnerEnv(t, nil)
	src := rangeSource("old", "/old.flac")
	src.ExpiresAt = 1
	e.save(t, src)
	if got := e.play(t); got != "audio:/fresh.flac" {
		t.Fatalf("played %q, want the fresh source, not the omitted old winner", got)
	}
	if n := e.resolve.Load(); n == 0 {
		t.Fatal("expired winner: the plugin was not asked")
	}
}
