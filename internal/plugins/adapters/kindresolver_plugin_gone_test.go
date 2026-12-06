package adapters_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/kindstream"
	"github.com/braedonsaunders/ether/internal/plugins"
	"github.com/braedonsaunders/ether/internal/plugins/adapters"
)

const goneSourcePlugin = "community.example.gonesource"

// goneRig is one kind plugin track whose /resolve answers plugin releases of a
// fake source plugin. The source plugin's open route answers the status set in
// openStatus for a release id (200 with a media url when absent).
type goneRig struct {
	h      *kindTestHarness
	kr     *adapters.KindResolver
	viewer *core.Viewer
	item   core.KindItem

	mu          sync.Mutex
	openStatus  map[string]int
	streamState map[string]int // HTTP status of a release's stream URL (200 when absent)
	excludes    [][]string
	hostRefused [][]string
	answer      func(exclude []string) []string // release ids offered, given client.exclude

	// Optional overrides, set by a rig option before the plugin is built.
	mkSource func(id string) core.PlayableSource // default goneSource
	engine   core.Engine                         // default kindFailoverEngine
	indexer  core.Indexer                        // default none
}

func goneSource(id string) core.PlayableSource {
	return core.PlayableSource{
		ID: id, Pattern: "release", MIME: "audio/flac",
		Release: &core.ReleaseHint{Candidate: &core.SourceCandidate{
			Title:         "Release " + id,
			PluginRelease: &core.PluginReleaseRef{Plugin: goneSourcePlugin, ID: id},
		}},
	}
}

func newGoneRig(t *testing.T, opts ...func(*goneRig)) *goneRig {
	t.Helper()
	g := &goneRig{openStatus: map[string]int{}, streamState: map[string]int{}, viewer: &core.Viewer{ID: 1, IsOwner: true}, mkSource: goneSource, engine: kindFailoverEngine{}}
	for _, o := range opts {
		o(g)
	}
	mediaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		g.mu.Lock()
		st := g.streamState[strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/"), ".flac")]
		g.mu.Unlock()
		if st != 0 {
			http.Error(w, "stream status", st)
			return
		}
		w.Header().Set("Content-Type", "audio/flac")
		_, _ = w.Write([]byte("audio:" + r.URL.Path))
	}))
	t.Cleanup(mediaSrv.Close)
	httpClient := &http.Client{Transport: hostRewriteTransport{target: mediaSrv.URL, base: mediaSrv.Client().Transport}}
	g.h = newKindTestHarness(t, 0, httpClient)
	ctx := context.Background()
	g.h.rt.callContext = func(_ context.Context, req plugins.Request) (plugins.Response, error) {
		switch {
		case req.Path == "/ether/health":
			return plugins.Response{Status: 200, Body: json.RawMessage(`{"status":"ok"}`)}, nil
		case req.Path == "/ether/v1/kinds/recordings/resolve":
			var body core.KindResolveRequest
			_ = json.Unmarshal(req.Body, &body)
			list := func(name string) []string {
				var out []string
				if raw, ok := body.Client[name].([]any); ok {
					for _, v := range raw {
						out = append(out, v.(string))
					}
				}
				return out
			}
			exclude := list("exclude")
			g.mu.Lock()
			g.excludes = append(g.excludes, exclude)
			g.hostRefused = append(g.hostRefused, list("host_refused"))
			ids := g.answer(exclude)
			g.mu.Unlock()
			var resp core.KindResolveResponse
			for _, id := range ids {
				resp.Sources = append(resp.Sources, g.mkSource(id))
			}
			resp.TTLSec = 600
			raw, _ := json.Marshal(resp)
			return plugins.Response{Status: 200, Body: raw}, nil
		case strings.HasPrefix(req.Path, "/ether/files/"):
			id := strings.TrimPrefix(req.Path, "/ether/files/")
			g.mu.Lock()
			st := g.openStatus[id]
			g.mu.Unlock()
			if st != 0 {
				return plugins.Response{Status: st, Body: json.RawMessage(`{}`)}, nil
			}
			return plugins.Response{Status: 200, Body: json.RawMessage(`{"files":[{"path":"a.flac","size":10}]}`)}, nil
		case strings.HasPrefix(req.Path, "/ether/open/"):
			id := strings.TrimPrefix(req.Path, "/ether/open/")
			g.mu.Lock()
			st := g.openStatus[id]
			g.mu.Unlock()
			if st != 0 {
				return plugins.Response{Status: st, Body: json.RawMessage(`{}`)}, nil
			}
			return plugins.Response{Status: 200, Body: json.RawMessage(`{"url":"https://media.example/` + id + `.flac"}`)}, nil
		default:
			return plugins.Response{Status: 200, Body: json.RawMessage(`{"items":[]}`)}, nil
		}
	}
	const pluginID = "community.example.gonekind"
	decl := recordingsKindDecl(true)
	decl["sync"] = map[string]any{"mode": "push"}
	installStudioManifest(t, g.h.mgr, map[string]any{
		"id": pluginID, "version": "1.0.0", "name": "Gone kind",
		"ether": map[string]any{
			"protocol": 1, "kind": "content", "summary": "Gone kind",
			"runtime":      map[string]any{"kind": "hosted", "entry": "dist/plugin.js"},
			"capabilities": []string{"catalog_provider", "kind_resolver"},
			"permissions":  map[string]any{"network": []string{"media.example"}},
			"strings":      map[string]any{"en": "i18n/en.json"},
			"contributes":  map[string]any{"mediaKinds": []map[string]any{decl}},
		},
	}, map[string][]byte{"i18n/en.json": []byte(`{"lib_name":"Gone"}`)})
	installStudioManifest(t, g.h.mgr, map[string]any{
		"id": goneSourcePlugin, "version": "1.0.0", "name": "Gone source",
		"ether": map[string]any{
			"protocol": 1, "kind": "source", "summary": "Gone source",
			"capabilities": []string{"stream_source"},
			"runtime":      map[string]any{"kind": "hosted", "entry": "dist/plugin.js"},
			"permissions":  map[string]any{"network": []string{"media.example"}},
			"contributes": map[string]any{"source": map[string]any{
				"class": "indexer", "search": map[string]any{"categories": []int{3000}},
			}},
		},
	}, nil)
	if _, err := g.h.mgr.HostFor(pluginID).KindUpsert(ctx, "recordings", []core.KindItem{
		{ID: "alb", Level: "album", Title: "Album"},
		{ID: "t1", Level: "track", ParentID: "alb", Index: 1, Title: "Track", Playable: true},
	}); err != nil {
		t.Fatalf("KindUpsert: %v", err)
	}
	g.kr = adapters.NewKindResolver(adapters.KindResolverDeps{
		Manager: g.h.mgr, Libraries: g.h.libs, Items: g.h.items, Blobs: g.h.blobs, Catalog: g.h.catalog,
		Engine: g.engine, Indexer: g.indexer,
		HTTP: httpClient, Now: func() time.Time { return time.Unix(1_800_000_000, 0) }, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	t.Cleanup(g.kr.Close)
	item, _, err := g.h.items.GetByExternal(ctx, pluginID, "recordings", "t1")
	if err != nil {
		t.Fatal(err)
	}
	g.item = item
	return g
}

func (g *goneRig) setStreamStatus(id string, st int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.streamState[id] = st
}

func (g *goneRig) setStatus(id string, st int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.openStatus[id] = st
}

// press opens the track once and returns the bytes served.
func (g *goneRig) press(t *testing.T) string {
	t.Helper()
	m, err := g.kr.OpenKindExcluding(context.Background(), g.viewer, g.item.Key, nil, nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer m.Closer.Close()
	b, _ := io.ReadAll(io.NewSectionReader(m.ReaderAt, 0, m.Size))
	return string(b)
}

func (g *goneRig) resolveCalls() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.excludes)
}

func (g *goneRig) savedID(t *testing.T) string {
	t.Helper()
	src, ok, _, err := g.h.items.GetPartResolutionForOpen(context.Background(), g.item.Ref, nil)
	if err != nil || !ok {
		return ""
	}
	return src.ID
}

// answerUnlessExcluded offers a first, and b only once a is excluded.
func answerUnlessExcluded(exclude []string) []string {
	if slices.Contains(exclude, "A") {
		return []string{"B"}
	}
	return []string{"A"}
}

// 404 and 410 from a source plugin's open and files routes are plugin
// answers (and still source-unavailable); every other failure is transient.
func TestPluginReleaseGoneStatusIsPluginAnswer(t *testing.T) {
	g := newGoneRig(t)
	g.answer = answerUnlessExcluded
	cand := core.SourceCandidate{PluginRelease: &core.PluginReleaseRef{Plugin: goneSourcePlugin, ID: "A"}}
	for _, tc := range []struct {
		status int
		gone   bool
	}{{404, true}, {410, true}, {500, false}, {502, false}, {429, false}, {503, false}} {
		t.Run(fmt.Sprint(tc.status), func(t *testing.T) {
			g.setStatus("A", tc.status)
			_, oerr := g.kr.OpenReleaseSource(context.Background(), goneSource("A"))
			_, ferr := g.kr.ResolveSources(context.Background(), "community.example.gonekind", core.SourceQuery{Kind: "release_files", Candidate: &cand})
			for name, err := range map[string]error{"open": oerr, "files": ferr} {
				if err == nil {
					t.Fatalf("%s: no error", name)
				}
				if !errors.Is(err, core.ErrSourceUnavailable) {
					t.Fatalf("%s: %v is not ErrSourceUnavailable", name, err)
				}
				if got := errors.Is(err, kindstream.ErrPluginAnswer); got != tc.gone {
					t.Fatalf("%s: ErrPluginAnswer = %v, want %v (%v)", name, got, tc.gone, err)
				}
			}
		})
	}
}

// A source that answers 404 (the plugin no longer has the release) is a plugin
// answer: the fallback that opens in its place is not saved and the candidate
// list is dropped, so the next press calls /resolve again. A transient 502
// leaves the saved fallback in place and the next press reuses it.
func TestPluginGoneOpenDropsCandidatesButTransientKeepsThem(t *testing.T) {
	for _, tc := range []struct {
		status       int
		wantResolves int
	}{{404, 2}, {410, 2}, {502, 1}} {
		t.Run(fmt.Sprint(tc.status), func(t *testing.T) {
			g := newGoneRig(t)
			g.answer = func([]string) []string { return []string{"A", "B"} }
			g.setStatus("A", tc.status)
			for i := 0; i < 2; i++ {
				if got := g.press(t); got != "audio:/B.flac" {
					t.Fatalf("press %d served %q, want B", i+1, got)
				}
			}
			if n := g.resolveCalls(); n != tc.wantResolves {
				t.Fatalf("resolve calls after two presses = %d, want %d", n, tc.wantResolves)
			}
		})
	}
}

// A candidate whose open answers gone is excluded, the plugin is re-asked
// in the same press.
func TestPluginGoneCandidateIsExcludedAndReasked(t *testing.T) {
	g := newGoneRig(t)
	g.answer = answerUnlessExcluded
	g.setStatus("A", 404)
	if got := g.press(t); got != "audio:/B.flac" {
		t.Fatalf("served %q, want B", got)
	}
	if n := g.resolveCalls(); n != 2 {
		t.Fatalf("resolve calls = %d, want 2", n)
	}
	if !slices.Contains(g.excludes[1], "A") || !slices.Contains(g.hostRefused[1], "A") {
		t.Fatalf("re-ask exclude %v host_refused %v, want A in both", g.excludes[1], g.hostRefused[1])
	}
}

// With the saved winner and candidates dropped, a second press within the
// refused window still sends A on its first /resolve.
func TestPluginGoneRefusalSurvivesToNextPress(t *testing.T) {
	g := newGoneRig(t)
	g.answer = answerUnlessExcluded
	g.setStatus("A", 404)
	g.press(t)
	if err := g.h.items.InvalidatePartResolution(context.Background(), g.item.Ref, nil); err != nil {
		t.Fatal(err)
	}
	g.kr.InvalidatePlugin("community.example.gonekind")
	before := g.resolveCalls()
	if got := g.press(t); got != "audio:/B.flac" {
		t.Fatalf("second press served %q, want B", got)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.excludes) <= before {
		t.Fatal("second press did not call /resolve")
	}
	if !slices.Contains(g.excludes[before], "A") || !slices.Contains(g.hostRefused[before], "A") {
		t.Fatalf("second press first exclude %v host_refused %v, want A in both", g.excludes[before], g.hostRefused[before])
	}
}

// A saved winner whose open answers gone is refused before the fresh
// search: the resolve carries it in exclude and host_refused.
func TestSavedWinnerGoneIsRefusedBeforeResolve(t *testing.T) {
	g := newGoneRig(t)
	g.answer = answerUnlessExcluded
	g.setStatus("A", 404)
	if err := g.h.items.SavePartResolution(context.Background(), g.item.Ref, nil, goneSource("A")); err != nil {
		t.Fatal(err)
	}
	if got := g.press(t); got != "audio:/B.flac" {
		t.Fatalf("served %q, want B", got)
	}
	if n := g.resolveCalls(); n != 1 {
		t.Fatalf("resolve calls = %d, want exactly 1 (A excluded from the first)", n)
	}
	if !slices.Contains(g.excludes[0], "A") || !slices.Contains(g.hostRefused[0], "A") {
		t.Fatalf("resolve exclude %v host_refused %v, want A in both", g.excludes[0], g.hostRefused[0])
	}
	if id := g.savedID(t); id != "B" {
		t.Fatalf("saved winner = %q, want B", id)
	}
}

// A saved winner that fails transiently is not refused: the fresh resolve
// carries no exclude.
func TestSavedWinnerTransientFailureIsNotRefused(t *testing.T) {
	g := newGoneRig(t)
	g.answer = func([]string) []string { return []string{"B"} }
	g.setStatus("A", 502)
	if err := g.h.items.SavePartResolution(context.Background(), g.item.Ref, nil, goneSource("A")); err != nil {
		t.Fatal(err)
	}
	if got := g.press(t); got != "audio:/B.flac" {
		t.Fatalf("served %q, want B", got)
	}
	if n := g.resolveCalls(); n != 1 {
		t.Fatalf("resolve calls = %d, want 1", n)
	}
	if len(g.excludes[0]) != 0 || len(g.hostRefused[0]) != 0 {
		t.Fatalf("resolve exclude %v host_refused %v, want none", g.excludes[0], g.hostRefused[0])
	}
}

// A stream URL that answers 410 or 404 during the open probe is the plugin's
// refusal: the release is excluded and the plugin re-asked in the same press.
func TestPluginStreamGoneIsRefusedAndReasked(t *testing.T) {
	for _, status := range []int{410, 404} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			g := newGoneRig(t)
			g.answer = answerUnlessExcluded
			g.setStreamStatus("A", status)
			if got := g.press(t); got != "audio:/B.flac" {
				t.Fatalf("served %q, want B", got)
			}
			if n := g.resolveCalls(); n != 2 {
				t.Fatalf("resolve calls = %d, want 2", n)
			}
			if !slices.Contains(g.excludes[1], "A") || !slices.Contains(g.hostRefused[1], "A") {
				t.Fatalf("re-ask exclude %v host_refused %v, want A in both", g.excludes[1], g.hostRefused[1])
			}
		})
	}
}

// A stream URL that answers 503 is transient: no refusal, no re-ask.
func TestPluginStreamUnavailableIsNotRefused(t *testing.T) {
	g := newGoneRig(t)
	g.answer = func([]string) []string { return []string{"A"} }
	g.setStreamStatus("A", 503)
	if m, err := g.kr.OpenKindExcluding(context.Background(), g.viewer, g.item.Key, nil, nil); err == nil {
		m.Closer.Close()
		t.Fatal("open succeeded, want failure")
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.excludes) != 1 || len(g.excludes[0]) != 0 || len(g.hostRefused[0]) != 0 {
		t.Fatalf("resolve calls %v host_refused %v, want one call with none", g.excludes, g.hostRefused)
	}
}

// A Part id issued for release A reaches the resolver after the decision of the
// same press opened B (A refused, forgotten). Preferring A fails again again (here the plugin's 404 on A, in the traced case ErrNotAvailable); the automatic open serves the saved winner B with no new
// /resolve.
func TestStaleIssuedReleaseNeedsAutomaticOpen(t *testing.T) {
	g := newGoneRig(t)
	g.answer = answerUnlessExcluded
	g.setStatus("A", 404)
	if got := g.press(t); got != "audio:/B.flac" {
		t.Fatalf("decision served %q, want B", got)
	}
	if g.savedID(t) != "B" {
		t.Fatalf("saved winner = %q, want B", g.savedID(t))
	}
	if _, err := g.kr.OpenKindSource(context.Background(), g.viewer, g.item.Key, "A", nil); err == nil {
		t.Fatal("open stale A succeeded, want a failure")
	}
	before := g.resolveCalls()
	if got := g.press(t); got != "audio:/B.flac" {
		t.Fatalf("automatic open served %q, want B", got)
	}
	if n := g.resolveCalls(); n != before {
		t.Fatalf("automatic open ran %d new /resolve calls, want 0", n-before)
	}
}
