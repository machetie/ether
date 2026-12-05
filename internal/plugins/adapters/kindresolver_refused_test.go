package adapters_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/braedonsaunders/ether/internal/config"
	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/kindstream"
	"github.com/braedonsaunders/ether/internal/plugins"
	"github.com/braedonsaunders/ether/internal/plugins/adapters"
	"github.com/braedonsaunders/ether/internal/resolver"
)

const (
	refusedHashBad   = "1111111111111111111111111111111111111111"
	refusedHashGood  = "2222222222222222222222222222222222222222"
	refusedHashFail  = "3333333333333333333333333333333333333333"
	refusedHashOther = "4444444444444444444444444444444444444444"
)

// refusedDebrid serves the failover payloads, but fails Acquire for some
// hashes with a plain (non plugin-answer) error.
type refusedDebrid struct {
	kindFailoverDebrid
	failHashes map[string]bool
}

func (d *refusedDebrid) Acquire(ctx context.Context, rel core.Release) ([]byte, error) {
	if d.failHashes[rel.InfoHash] {
		return nil, errors.New("connection reset by peer")
	}
	return d.kindFailoverDebrid.Acquire(ctx, rel)
}

func refusedBadSource() core.PlayableSource {
	return core.PlayableSource{
		ID: "bad-copy", Pattern: "release", MIME: "application/octet-stream",
		CRC32:   "00000000", // wrong: Ether refuses it with ErrPluginAnswer
		Release: &core.ReleaseHint{InfoHash: refusedHashBad, File: "bad.bin"},
	}
}

func refusedGoodSource() core.PlayableSource {
	return core.PlayableSource{
		ID: "good-copy", Pattern: "release", MIME: "application/octet-stream",
		Release: &core.ReleaseHint{InfoHash: refusedHashGood, File: "good.bin"},
	}
}

func refusedFailingSource() core.PlayableSource {
	return core.PlayableSource{
		ID: "flaky-copy", Pattern: "release", MIME: "application/octet-stream",
		Release: &core.ReleaseHint{InfoHash: refusedHashFail, File: "flaky.bin"},
	}
}

type refusedRig struct {
	kr     *adapters.KindResolver
	viewer *core.Viewer
	key    core.RatingKey

	mu          sync.Mutex
	excludes    [][]string      // client.exclude of every /resolve call, in order
	deadlines   []time.Duration // guest deadline (req.Deadline) of every /resolve call
	answer      func(call int, exclude []string) (int, core.KindResolveResponse)
	clock       time.Time
	hostRefused [][]string // client.host_refused of every /resolve call
	upgrades    []bool     // client.upgrade of every /resolve call
	res         *resolver.Service
	failCall    int // a /resolve call that returns a simulated deadline error
}

func (g *refusedRig) calls() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.excludes)
}

func (g *refusedRig) exclude(call int) []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.excludes[call]
}

func (g *refusedRig) advance(d time.Duration) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.clock = g.clock.Add(d)
}

func newRefusedRig(t *testing.T, answer func(call int, exclude []string) (int, core.KindResolveResponse)) *refusedRig {
	t.Helper()
	h := newKindTestHarness(t, 0, nil)
	ctx := context.Background()
	g := &refusedRig{
		res:    resolver.New(&kindFailoverIndexer{}, nil, nil, config.Defaults(""), resolver.Options{}),
		answer: answer,
		clock:  time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC),
		viewer: &core.Viewer{ID: 1, IsOwner: true},
	}
	deb := &refusedDebrid{
		kindFailoverDebrid: kindFailoverDebrid{payloads: map[string][]byte{
			refusedHashBad:   []byte("BAD-COPY-BYTES"),
			refusedHashGood:  []byte("GOOD-COPY-BYTES"),
			refusedHashOther: []byte("OTHER-COPY-BYTES"),
		}},
		failHashes: map[string]bool{refusedHashFail: true},
	}
	g.kr = adapters.NewKindResolver(adapters.KindResolverDeps{
		Manager:   h.mgr,
		Libraries: h.libs,
		Items:     h.items,
		Blobs:     h.blobs,
		Catalog:   h.catalog,
		Debrid:    deb,
		Engine:    kindFailoverEngine{},
		Resolver:  g.res,
		// As live: opens run in play mode, with the flight waiter.
		PreparingWait: 30 * time.Second,
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
		Now: func() time.Time {
			g.mu.Lock()
			defer g.mu.Unlock()
			return g.clock
		},
	})

	h.rt.callContext = func(ctx context.Context, req plugins.Request) (plugins.Response, error) {
		switch req.Path {
		case "/ether/health":
			return plugins.Response{Status: http.StatusOK, Body: json.RawMessage(`{"status":"ok"}`)}, nil
		case "/ether/v1/kinds/recordings/resolve":
			var blocked bool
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
			g.deadlines = append(g.deadlines, req.Deadline)
			g.hostRefused = append(g.hostRefused, list("host_refused"))
			up, _ := body.Client["upgrade"].(bool)
			g.upgrades = append(g.upgrades, up)
			call := len(g.excludes)
			blocked = call == g.failCall
			g.mu.Unlock()
			if blocked {
				return plugins.Response{}, context.DeadlineExceeded
			}
			status, resp := g.answer(call, exclude)
			if status == http.StatusNotFound {
				return plugins.Response{Status: status, Body: json.RawMessage(`{}`)}, nil
			}
			resp.TTLSec = 600
			raw, _ := json.Marshal(resp)
			return plugins.Response{Status: status, Body: raw}, nil
		default:
			return plugins.Response{Status: http.StatusOK, Body: json.RawMessage(`{"items":[]}`)}, nil
		}
	}

	const pluginID = "community.example.kindrefused"
	decl := recordingsKindDecl(true)
	decl["sync"] = map[string]any{"mode": "push"}
	installStudioManifest(t, h.mgr, map[string]any{
		"id":      pluginID,
		"version": "1.0.0",
		"name":    "Kind refused Test",
		"ether": map[string]any{
			"protocol":     1,
			"kind":         "content",
			"summary":      "Kind refused test",
			"runtime":      map[string]any{"kind": "hosted", "entry": "dist/plugin.js"},
			"capabilities": []string{"catalog_provider", "kind_resolver"},
			"strings":      map[string]any{"en": "i18n/en.json"},
			"contributes":  map[string]any{"mediaKinds": []map[string]any{decl}},
		},
	}, map[string][]byte{"i18n/en.json": []byte(`{"lib_name":"Recordings"}`)})

	host := h.mgr.HostFor(pluginID)
	if _, err := host.KindUpsert(ctx, "recordings", []core.KindItem{
		{ID: "alb-1", Level: "album", Title: "Album 1"},
		{ID: "trk-1", Level: "track", ParentID: "alb-1", Index: 1, Title: "Track 1", Playable: true},
	}); err != nil {
		t.Fatalf("KindUpsert: %v", err)
	}
	trk, _, err := h.items.GetByExternal(ctx, pluginID, "recordings", "trk-1")
	if err != nil {
		t.Fatalf("GetByExternal: %v", err)
	}
	g.key = trk.Key
	return g
}

func (g *refusedRig) open(t *testing.T, ctx context.Context, exclude []string) (string, error) {
	t.Helper()
	m, err := g.kr.OpenKindExcluding(ctx, g.viewer, g.key, nil, exclude)
	if err != nil {
		return "", err
	}
	got, _ := io.ReadAll(io.NewSectionReader(m.ReaderAt, 0, m.Size))
	_ = m.Closer.Close()
	return string(got), nil
}

func answerBy(first, rest core.KindResolveResponse) func(int, []string) (int, core.KindResolveResponse) {
	return func(call int, _ []string) (int, core.KindResolveResponse) {
		if call == 1 {
			return http.StatusOK, first
		}
		return http.StatusOK, rest
	}
}

func sourcesOf(srcs ...core.PlayableSource) core.KindResolveResponse {
	return core.KindResolveResponse{Sources: srcs}
}

// (b) A refused single-source answer: the host re-asks once with the refused
// id excluded, and opens the copy the plugin then offers.
func TestKindResolverRefusedReaskOpensOtherCopy(t *testing.T) {
	g := newRefusedRig(t, answerBy(sourcesOf(refusedBadSource()), sourcesOf(refusedGoodSource())))
	got, err := g.open(t, context.Background(), nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if got != "GOOD-COPY-BYTES" {
		t.Fatalf("served %q, want the re-asked copy", got)
	}
	if g.calls() != 2 {
		t.Fatalf("resolve calls = %d, want 2", g.calls())
	}
	if len(g.exclude(0)) != 0 {
		t.Fatalf("first ask sent exclude %v", g.exclude(0))
	}
	if !slices.Contains(g.exclude(1), "bad-copy") {
		t.Fatalf("re-ask exclude = %v, want it to hold bad-copy", g.exclude(1))
	}
}

// The re-ask reaches the guest with its own short deadline, not the flight's
// 55 s; the music plugin answers fast only for a deadline of 3 s or less.
func TestKindResolverRefusedReaskGuestDeadline(t *testing.T) {
	g := newRefusedRig(t, answerBy(sourcesOf(refusedBadSource()), sourcesOf(refusedGoodSource())))
	if _, err := g.open(t, context.Background(), nil); err != nil {
		t.Fatalf("open: %v", err)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.deadlines) != 2 {
		t.Fatalf("resolve calls = %d, want 2", len(g.deadlines))
	}
	if d := g.deadlines[0]; d <= 3*time.Second {
		t.Fatalf("first ask deadline = %v, want the normal long slice", d)
	}
	if d := g.deadlines[1]; d <= 0 || d > 3*time.Second {
		t.Fatalf("re-ask guest deadline = %v, want 0 < d <= 3 s", d)
	}
}

// A re-ask the plugin does not answer within its cap ends the press with the
// original refusal, well before the press deadline, and leaves nothing behind:
// the next press makes a fresh call with the exclude.
func TestKindResolverRefusedReaskTimesOutCleanly(t *testing.T) {
	g := newRefusedRig(t, func(call int, _ []string) (int, core.KindResolveResponse) {
		if call == 1 {
			return http.StatusOK, sourcesOf(refusedBadSource())
		}
		return http.StatusOK, sourcesOf(refusedGoodSource())
	})
	g.failCall = 2
	_, err := g.open(t, t.Context(), nil)
	if err == nil || !strings.Contains(err.Error(), kindstream.ErrPluginAnswer.Error()) {
		t.Fatalf("open = %v, want the original refusal", err)
	}
	if g.calls() != 2 {
		t.Fatalf("resolve calls = %d, want 2", g.calls())
	}
	got, err := g.open(t, context.Background(), nil)
	if err != nil || got != "GOOD-COPY-BYTES" {
		t.Fatalf("next press = (%q, %v), want a fresh answer", got, err)
	}
	if g.calls() != 3 || !slices.Contains(g.exclude(2), "bad-copy") {
		t.Fatalf("next press: calls = %d, exclude = %v, want a fresh call excluding bad-copy", g.calls(), g.exclude(2))
	}
}

// (c) The plugin keeps offering only the refused copy, or nothing: the
// original refusal is returned after exactly one re-ask.
func TestKindResolverRefusedReaskNothingNew(t *testing.T) {
	for name, rest := range map[string]func(int, []string) (int, core.KindResolveResponse){
		"same copy": func(call int, _ []string) (int, core.KindResolveResponse) {
			return http.StatusOK, sourcesOf(refusedBadSource())
		},
		"pending": func(call int, _ []string) (int, core.KindResolveResponse) {
			if call == 1 {
				return http.StatusOK, sourcesOf(refusedBadSource())
			}
			return http.StatusAccepted, core.KindResolveResponse{Pending: true}
		},
		"nothing": func(call int, _ []string) (int, core.KindResolveResponse) {
			if call == 1 {
				return http.StatusOK, sourcesOf(refusedBadSource())
			}
			return http.StatusNotFound, core.KindResolveResponse{}
		},
	} {
		t.Run(name, func(t *testing.T) {
			g := newRefusedRig(t, rest)
			_, err := g.open(t, context.Background(), nil)
			if err == nil {
				t.Fatal("open succeeded, want the refusal")
			}
			if g.calls() != 2 {
				t.Fatalf("resolve calls = %d, want 2 (one re-ask, no more)", g.calls())
			}
			if !strings.Contains(err.Error(), kindstream.ErrPluginAnswer.Error()) {
				t.Fatalf("error = %v, want the original refusal", err)
			}
		})
	}
}

// (d) Too little time for a re-ask: the plugin is asked once; the next open
// with no explicit exclude sends the refused ids.
func TestKindResolverRefusedMemoryOnShortDeadline(t *testing.T) {
	g := newRefusedRig(t, answerBy(sourcesOf(refusedBadSource()), sourcesOf(refusedGoodSource())))
	short, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := g.open(t, short, nil); err == nil {
		t.Fatal("first open succeeded, want the refusal")
	}
	if g.calls() != 1 {
		t.Fatalf("resolve calls = %d, want 1 (no re-ask with 2 s left)", g.calls())
	}
	got, err := g.open(t, context.Background(), nil)
	if err != nil {
		t.Fatalf("second open: %v", err)
	}
	if got != "GOOD-COPY-BYTES" {
		t.Fatalf("second open served %q", got)
	}
	if g.calls() != 2 || !slices.Contains(g.exclude(1), "bad-copy") {
		t.Fatalf("second open: calls = %d, exclude = %v, want bad-copy excluded", g.calls(), g.exclude(1))
	}
}

// (e) After the memory's 10 minutes the next open sends no exclude.
func TestKindResolverRefusedMemoryExpires(t *testing.T) {
	g := newRefusedRig(t, answerBy(sourcesOf(refusedBadSource()), sourcesOf(refusedGoodSource())))
	short, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := g.open(t, short, nil); err == nil {
		t.Fatal("first open succeeded, want the refusal")
	}
	g.advance(10*time.Minute + time.Second)
	if _, err := g.open(t, context.Background(), nil); err != nil {
		t.Fatalf("second open: %v", err)
	}
	if g.calls() != 2 || len(g.exclude(1)) != 0 {
		t.Fatalf("after expiry: calls = %d, exclude = %v, want none", g.calls(), g.exclude(1))
	}
}

// (f) An explicit caller exclude is still sent and still filters, merged with
// the remembered ids.
func TestKindResolverRefusedMemoryMergesExplicitExclude(t *testing.T) {
	other := refusedGoodSource()
	other.ID = "other-copy"
	other.Release = &core.ReleaseHint{InfoHash: refusedHashOther, File: "other.bin"}
	g := newRefusedRig(t, func(call int, _ []string) (int, core.KindResolveResponse) {
		if call == 1 {
			return http.StatusOK, sourcesOf(refusedBadSource())
		}
		return http.StatusOK, sourcesOf(refusedBadSource(), other, refusedGoodSource())
	})
	short, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := g.open(t, short, nil); err == nil {
		t.Fatal("first open succeeded, want the refusal")
	}
	got, err := g.open(t, context.Background(), []string{"other-copy"})
	if err != nil {
		t.Fatalf("second open: %v", err)
	}
	if got != "GOOD-COPY-BYTES" {
		t.Fatalf("served %q, want the one copy neither excluded nor refused", got)
	}
	ex := g.exclude(1)
	if !slices.Contains(ex, "other-copy") || !slices.Contains(ex, "bad-copy") {
		t.Fatalf("second open exclude = %v, want other-copy and bad-copy", ex)
	}
}

// (g) A failure that is not a refusal of the plugin's answer records nothing
// and does not re-ask.
func TestKindResolverNonRefusalFailureNotRemembered(t *testing.T) {
	g := newRefusedRig(t, answerBy(sourcesOf(refusedFailingSource()), sourcesOf(refusedGoodSource())))
	if _, err := g.open(t, context.Background(), nil); err == nil {
		t.Fatal("open succeeded, want the network failure")
	}
	if g.calls() != 1 {
		t.Fatalf("resolve calls = %d, want 1 (no re-ask)", g.calls())
	}
	// The second open may fail the same way; it must not send an exclude.
	_, _ = g.open(t, context.Background(), nil)
	for i := 0; i < g.calls(); i++ {
		if len(g.exclude(i)) != 0 {
			t.Fatalf("call %d sent exclude %v, want none", i, g.exclude(i))
		}
	}
}

func (g *refusedRig) hostRefusedOf(call int) []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.hostRefused[call]
}

// refuseOnce refuses the bad copy under a short deadline (no re-ask), leaving
// it in the host's memory.
func (g *refusedRig) refuseOnce(t *testing.T) {
	t.Helper()
	short, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := g.open(t, short, nil); err == nil {
		t.Fatal("first open succeeded, want the refusal")
	}
}

// client.host_refused: sent on the re-ask and on the next press from memory,
// holds only host-refused ids (never a user's own exclude), and is absent on a
// press with nothing remembered.
func TestKindResolverHostRefusedSignal(t *testing.T) {
	t.Run("re-ask", func(t *testing.T) {
		g := newRefusedRig(t, answerBy(sourcesOf(refusedBadSource()), sourcesOf(refusedGoodSource())))
		if _, err := g.open(t, context.Background(), nil); err != nil {
			t.Fatalf("open: %v", err)
		}
		if len(g.hostRefusedOf(0)) != 0 {
			t.Fatalf("first ask carried host_refused %v", g.hostRefusedOf(0))
		}
		hr := g.hostRefusedOf(1)
		if !slices.Contains(hr, "bad-copy") {
			t.Fatalf("re-ask host_refused = %v, want bad-copy", hr)
		}
		for _, id := range hr {
			if !slices.Contains(g.exclude(1), id) {
				t.Fatalf("host_refused id %q is not in exclude %v", id, g.exclude(1))
			}
		}
	})
	t.Run("next press from memory", func(t *testing.T) {
		g := newRefusedRig(t, answerBy(sourcesOf(refusedBadSource()), sourcesOf(refusedGoodSource())))
		g.refuseOnce(t)
		if _, err := g.open(t, context.Background(), nil); err != nil {
			t.Fatalf("second open: %v", err)
		}
		if hr := g.hostRefusedOf(1); !slices.Contains(hr, "bad-copy") {
			t.Fatalf("host_refused = %v, want bad-copy", hr)
		}
	})
	t.Run("user failover without memory", func(t *testing.T) {
		g := newRefusedRig(t, answerBy(sourcesOf(refusedGoodSource()), sourcesOf(refusedGoodSource())))
		if _, err := g.open(t, context.Background(), []string{"user-picked-away"}); err != nil {
			t.Fatalf("open: %v", err)
		}
		if !slices.Contains(g.exclude(0), "user-picked-away") || len(g.hostRefusedOf(0)) != 0 {
			t.Fatalf("exclude = %v, host_refused = %v, want the user's id only in exclude", g.exclude(0), g.hostRefusedOf(0))
		}
	})
	t.Run("user failover with memory", func(t *testing.T) {
		g := newRefusedRig(t, answerBy(sourcesOf(refusedBadSource()), sourcesOf(refusedGoodSource())))
		g.refuseOnce(t)
		if _, err := g.open(t, context.Background(), []string{"user-picked-away"}); err != nil {
			t.Fatalf("second open: %v", err)
		}
		if hr := g.hostRefusedOf(1); len(hr) != 0 {
			t.Fatalf("user failover carried host_refused %v, want none", hr)
		}
		if ex := g.exclude(1); !slices.Contains(ex, "user-picked-away") || !slices.Contains(ex, "bad-copy") {
			t.Fatalf("exclude = %v, want the user's id and the remembered bad-copy", ex)
		}
	})
	t.Run("plain press", func(t *testing.T) {
		g := newRefusedRig(t, answerBy(sourcesOf(refusedGoodSource()), sourcesOf(refusedGoodSource())))
		if _, err := g.open(t, context.Background(), nil); err != nil {
			t.Fatalf("open: %v", err)
		}
		if len(g.hostRefusedOf(0)) != 0 || len(g.exclude(0)) != 0 || g.calls() != 1 {
			t.Fatalf("plain press sent exclude %v host_refused %v", g.exclude(0), g.hostRefusedOf(0))
		}
	})
}

// Both the release id (kind:<hash>) and the plugin's source id are stored and
// matched: a plugin that renames its source id for the same release must still
// have it dropped by the host's filter, and both forms are sent.
func TestKindResolverRefusedStoresReleaseAndSourceID(t *testing.T) {
	renamed := core.PlayableSource{
		ID: "bad-copy-renamed", Pattern: "release", MIME: "application/octet-stream",
		Release: &core.ReleaseHint{InfoHash: refusedHashBad, File: "bad.bin"}, // no CRC: it would open if not filtered
	}
	g := newRefusedRig(t, func(call int, _ []string) (int, core.KindResolveResponse) {
		if call == 1 {
			return http.StatusOK, sourcesOf(refusedBadSource())
		}
		return http.StatusOK, sourcesOf(renamed, refusedGoodSource())
	})
	g.refuseOnce(t)
	got, err := g.open(t, context.Background(), nil)
	if err != nil || got != "GOOD-COPY-BYTES" {
		t.Fatalf("second open = (%q, %v), want the host to drop the renamed copy by release id", got, err)
	}
	var releaseForm bool
	for _, id := range g.exclude(1) {
		if strings.HasPrefix(id, "kind:") && strings.Contains(id, refusedHashBad) {
			releaseForm = true
		}
	}
	if !releaseForm || !slices.Contains(g.exclude(1), "bad-copy") {
		t.Fatalf("exclude = %v, want the release id (kind:<hash>) and the source id", g.exclude(1))
	}
}

// A remembered viewer version choice must not re-serve a refused copy: with
// refused ids in memory the choice branch resolves with exclusions.
func TestKindResolverRefusedFiltersViewerChoice(t *testing.T) {
	g := newRefusedRig(t, func(call int, _ []string) (int, core.KindResolveResponse) {
		if call == 1 {
			return http.StatusOK, sourcesOf(refusedBadSource())
		}
		return http.StatusOK, sourcesOf(refusedBadSource(), refusedGoodSource())
	})
	title := &core.Title{Key: g.key, Type: core.TypeMovie, Title: "Track 1"}
	rel := core.Release{ID: "kind:" + refusedHashBad, InfoHash: refusedHashBad}
	if err := g.res.RecordViewerChoice(context.Background(), g.viewer.ID, title, rel.ID, rel, nil); err != nil {
		t.Fatalf("RecordViewerChoice: %v", err)
	}
	g.refuseOnce(t)
	got, err := g.open(t, context.Background(), nil)
	if err != nil || got != "GOOD-COPY-BYTES" {
		t.Fatalf("second open = (%q, %v)", got, err)
	}
	if g.calls() != 2 || !slices.Contains(g.exclude(1), "bad-copy") {
		t.Fatalf("calls = %d, second exclude = %v, want one more call that already excludes bad-copy", g.calls(), g.exclude(len(g.excludes)-1))
	}
}

// Remembered ids are not a user failover in the decision history; an explicit
// exclude is.
func TestKindResolverRefusedMemoryIsNotCountedAsFailover(t *testing.T) {
	g := newRefusedRig(t, answerBy(sourcesOf(refusedBadSource()), sourcesOf(refusedGoodSource())))
	g.refuseOnce(t)
	if _, err := g.open(t, context.Background(), nil); err != nil {
		t.Fatalf("second open: %v", err)
	}
	last := func() resolver.HistoryRecord {
		t.Helper()
		recs, _, err := g.res.History(context.Background(), resolver.HistoryFilter{TitleKey: g.key})
		if err != nil || len(recs) == 0 {
			t.Fatalf("History = (%d records, %v)", len(recs), err)
		}
		return recs[0]
	}
	if rec := last(); rec.Failover || rec.Error != "" {
		t.Fatalf("memory-only press recorded failover=%v err=%q, want a plain success", rec.Failover, rec.Error)
	}
	if _, err := g.open(t, context.Background(), []string{"user-picked-away"}); err != nil {
		t.Fatalf("third open: %v", err)
	}
	if rec := last(); !rec.Failover {
		t.Fatal("explicit exclude was not recorded as a failover")
	}
}

// A user failover whose open is refused does not re-ask: the user already asked
// for a different version, and the plugin keeps its failover search. Remembered
// ids still join exclude but are not sent as host_refused.
func TestKindResolverUserFailoverRefusalDoesNotReask(t *testing.T) {
	// A second bad copy, not excluded by anything: the failover open reaches it and
	// is refused again.
	bad2 := refusedBadSource()
	bad2.ID = "bad-copy-2"
	bad2.Release = &core.ReleaseHint{InfoHash: "5555555555555555555555555555555555555555", File: "bad2.bin"}
	g := newRefusedRig(t, func(call int, _ []string) (int, core.KindResolveResponse) {
		if call == 1 {
			return http.StatusOK, sourcesOf(refusedBadSource())
		}
		return http.StatusOK, sourcesOf(refusedBadSource(), bad2)
	})
	g.refuseOnce(t) // memory holds bad-copy
	if g.calls() != 1 {
		t.Fatalf("setup calls = %d, want 1", g.calls())
	}
	if _, err := g.open(t, context.Background(), []string{"user-picked-away"}); err == nil {
		t.Fatal("open succeeded, want the refusal")
	}
	if g.calls() != 2 {
		t.Fatalf("resolve calls = %d, want 2 (one for the failover, no re-ask)", g.calls())
	}
	if ex := g.exclude(1); !slices.Contains(ex, "user-picked-away") || !slices.Contains(ex, "bad-copy") {
		t.Fatalf("exclude = %v, want caller and remembered ids", ex)
	}
	if hr := g.hostRefusedOf(1); len(hr) != 0 {
		t.Fatalf("host_refused = %v, want none on a user failover", hr)
	}
}

// An upgrade ask sends client.upgrade, never joins or feeds a press, and does
// not store candidates or a winner: the next plain press asks the plugin again
// and sends no upgrade flag.
func TestKindResolverUpgradeAskWire(t *testing.T) {
	g := newRefusedRig(t, answerBy(sourcesOf(refusedGoodSource()), sourcesOf(refusedGoodSource())))
	n, err := g.kr.UpgradeAsk(context.Background(), g.viewer, g.key)
	if err != nil || n != 1 {
		t.Fatalf("UpgradeAsk = %d, %v", n, err)
	}
	if got, err := g.open(t, context.Background(), nil); err != nil || got == "" {
		t.Fatalf("open after ask = %q, %v", got, err)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.upgrades) != 2 || !g.upgrades[0] || g.upgrades[1] {
		t.Fatalf("client.upgrade per call = %v, want [true false] (ask stored nothing a press could reuse)", g.upgrades)
	}
}

// The whole path from a real open: a provisional winner is served and saved,
// the loop asks once more (client.upgrade, one plugin call), waits while a
// session holds the track's key, then releases when it ends. The first open's
// media keeps reading the old copy, and the next open serves the new lead.
func TestKindResolverUpgradeEndToEnd(t *testing.T) {
	prov := refusedGoodSource()
	prov.Provisional = true
	better := refusedGoodSource()
	better.ID = "better-copy"
	better.Release = &core.ReleaseHint{InfoHash: refusedHashOther, File: "other.bin"}
	g := newRefusedRig(t, func(call int, _ []string) (int, core.KindResolveResponse) {
		if call == 1 {
			return http.StatusOK, sourcesOf(prov)
		}
		return http.StatusOK, sourcesOf(better, prov)
	})
	var mu sync.Mutex
	var checked []core.RatingKey
	g.kr.SetUpgradeSeams(
		func(ctx context.Context, _ time.Duration) error { return ctx.Err() },
		func(k core.RatingKey) bool {
			mu.Lock()
			defer mu.Unlock()
			checked = append(checked, k)
			return len(checked) <= 2 // a session holds the track for two checks
		})

	m, err := g.kr.OpenKindExcluding(context.Background(), g.viewer, g.key, nil, nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	g.kr.WaitUpgrades()
	if g.calls() != 2 {
		t.Fatalf("plugin calls = %d, want the press and one ask", g.calls())
	}
	g.mu.Lock()
	ups := slices.Clone(g.upgrades)
	g.mu.Unlock()
	if len(ups) != 2 || ups[0] || !ups[1] {
		t.Fatalf("client.upgrade per call = %v, want [false true]", ups)
	}
	mu.Lock()
	n := len(checked)
	for _, k := range checked {
		if k != g.key {
			t.Errorf("held check for key %v, want the track's key %v", k, g.key)
		}
	}
	mu.Unlock()
	if n != 3 {
		t.Fatalf("held checks = %d, want 3 (held twice, then free)", n)
	}
	// The playing media is untouched by the release.
	got, err := io.ReadAll(io.NewSectionReader(m.ReaderAt, 0, m.Size))
	if err != nil || string(got) != "GOOD-COPY-BYTES" {
		t.Fatalf("first open reads %q, %v after the release, want its own copy", got, err)
	}
	_ = m.Closer.Close()
	// The next open serves the new lead from the stored list: no new call.
	next, err := g.open(t, context.Background(), nil)
	if err != nil || next != "OTHER-COPY-BYTES" {
		t.Fatalf("next open = %q, %v, want the new lead", next, err)
	}
	if g.calls() != 2 {
		t.Fatalf("next open called the plugin again (%d calls)", g.calls())
	}
}
