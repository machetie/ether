package adapters

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/pluginitems"
	"github.com/braedonsaunders/ether/internal/plugins"
	"github.com/braedonsaunders/ether/internal/plugins/wasm"
)

type prewarmCalls struct {
	mu      sync.Mutex
	paths   []string
	bodies  []json.RawMessage
	bg      []bool
	release chan struct{}
	seen    chan struct{}
}

func (p *prewarmCalls) call(ctx context.Context, id string, req plugins.Request) (plugins.Response, error) {
	p.mu.Lock()
	p.paths = append(p.paths, req.Path)
	p.bodies = append(p.bodies, req.Body)
	p.bg = append(p.bg, wasm.IsBackgroundCall(ctx))
	p.mu.Unlock()
	p.seen <- struct{}{}
	<-p.release
	return plugins.Response{Status: 200}, nil
}

func (p *prewarmCalls) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.paths)
}

func prewarmFixture(prewarm *plugins.KindPrewarmDecl) (pluginitems.KindRecord, core.Library, core.KindItem, []core.KindItem) {
	rec := pluginitems.KindRecord{
		PluginID: "ether.music",
		KindKey:  "music",
		Decl: plugins.MediaKindMeta{
			Key:   "music",
			Media: string(core.MediaClassMusic),
			Levels: []plugins.KindLevel{
				{Key: "album", Role: string(core.MediaRoleAlbum), Container: true},
				{Key: "track", Role: string(core.MediaRoleTrack), Playable: true},
			},
			Prewarm: prewarm,
		},
	}
	lib := core.Library{Key: "lib-music"}
	album := core.KindItem{Ref: core.ItemRef("album-1"), ID: "album-1", Level: "album"}
	tracks := []core.KindItem{{Ref: core.ItemRef("t1"), ID: "t1", ParentID: "album-1", Level: "track", Playable: true}}
	return rec, lib, album, tracks
}

func TestKindPrewarmOncePerAlbumAndNeverBlocks(t *testing.T) {
	calls := &prewarmCalls{release: make(chan struct{}), seen: make(chan struct{}, 4)}
	now := time.Unix(1_700_000_000, 0)
	c := &KindCatalog{}
	c.prewarm.call = calls.call
	c.prewarm.now = func() time.Time { return now }
	rec, lib, album, tracks := prewarmFixture(&plugins.KindPrewarmDecl{Route: "/ether/job/resolve-album"})

	// The warm-up call is held open; the read must still return at once.
	done := make(chan struct{})
	go func() {
		c.maybePrewarm(context.Background(), rec, lib, album, tracks)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("maybePrewarm blocked on the plugin call")
	}
	<-calls.seen
	if calls.count() != 1 || calls.paths[0] != "/ether/job/resolve-album" || !calls.bg[0] {
		t.Fatalf("calls = %v background = %v", calls.paths, calls.bg)
	}
	var req core.KindResolveRequest
	if err := json.Unmarshal(calls.bodies[0], &req); err != nil || req.LibraryKey != "lib-music" || req.Item.ID != "t1" || req.Item.ParentID != "album-1" {
		t.Fatalf("body = %s (%v)", calls.bodies[0], err)
	}

	// A second read within 10 minutes, even after the first call ended, does not call.
	close(calls.release)
	time.Sleep(20 * time.Millisecond)
	now = now.Add(9 * time.Minute)
	c.maybePrewarm(context.Background(), rec, lib, album, tracks)
	time.Sleep(20 * time.Millisecond)
	if calls.count() != 1 {
		t.Fatalf("second read within 10 minutes made %d calls", calls.count())
	}
	// After 10 minutes it warms again.
	now = now.Add(2 * time.Minute)
	c.maybePrewarm(context.Background(), rec, lib, album, tracks)
	<-calls.seen
	if calls.count() != 2 {
		t.Fatalf("read after 10 minutes made %d calls, want 2", calls.count())
	}
}

func TestKindPrewarmOffByDefaultAndMusicAlbumsOnly(t *testing.T) {
	calls := &prewarmCalls{release: make(chan struct{}), seen: make(chan struct{}, 4)}
	close(calls.release)
	c := &KindCatalog{}
	c.prewarm.call = calls.call

	rec, lib, album, tracks := prewarmFixture(nil)
	c.maybePrewarm(context.Background(), rec, lib, album, tracks)

	rec, lib, album, tracks = prewarmFixture(&plugins.KindPrewarmDecl{Route: "/ether/job/resolve-album"})
	c.maybePrewarm(context.Background(), rec, lib, album, nil)
	artist := album
	artist.Level = "track" // not an album
	c.maybePrewarm(context.Background(), rec, lib, artist, tracks)
	rec.Decl.Media = string(core.MediaClassAudiobook)
	rec.Decl.Levels[0].Role = string(core.MediaRoleArtist)
	c.maybePrewarm(context.Background(), rec, lib, album, tracks)

	time.Sleep(50 * time.Millisecond)
	if n := calls.count(); n != 0 {
		t.Fatalf("made %d calls, want none", n)
	}
}

func TestKindPrewarmCapsInFlightAndSkipsExtra(t *testing.T) {
	calls := &prewarmCalls{release: make(chan struct{}), seen: make(chan struct{}, 8)}
	c := &KindCatalog{}
	c.prewarm.call = calls.call
	rec, lib, _, tracks := prewarmFixture(&plugins.KindPrewarmDecl{Route: "/ether/job/resolve-album"})
	open := func(id string) {
		a := core.KindItem{Ref: core.ItemRef(id), ID: id, Level: "album"}
		c.maybePrewarm(context.Background(), rec, lib, a, tracks)
	}
	open("a1")
	open("a2")
	<-calls.seen
	<-calls.seen
	// Skipped, not queued: the cap protects the plugin's job lane, and a
	// queued warm-up would run long after the album was opened.
	open("a3")
	time.Sleep(20 * time.Millisecond)
	if n := calls.count(); n != 2 {
		t.Fatalf("calls with the cap reached = %d, want 2", n)
	}
	close(calls.release)
	time.Sleep(20 * time.Millisecond)
	// A skipped album is not remembered, so a later open warms it.
	open("a3")
	<-calls.seen
	if n := calls.count(); n != 3 {
		t.Fatalf("calls after a slot freed = %d, want 3", n)
	}
}

func TestKindPrewarmTrackedAlbumsAreBounded(t *testing.T) {
	var p kindPrewarmer
	now := time.Unix(1_700_000_000, 0)
	p.now = func() time.Time { return now }
	n := 0
	var mu sync.Mutex
	call := func(context.Context, string, plugins.Request) (plugins.Response, error) {
		mu.Lock()
		n++
		mu.Unlock()
		return plugins.Response{}, nil
	}
	track := core.KindItem{ID: "t", Playable: true}
	for i := 0; i < kindPrewarmMaxTracked+50; i++ {
		p.start(nil, "p", "/ether/job/x", "lib", core.ItemRef("album-"+time.Duration(i).String()), track, call)
		for { // let the call finish so the in-flight cap is not what limits us
			p.mu.Lock()
			r := p.running
			p.mu.Unlock()
			if r == 0 {
				break
			}
			time.Sleep(time.Millisecond)
		}
	}
	p.mu.Lock()
	tracked := len(p.last)
	p.mu.Unlock()
	if tracked > kindPrewarmMaxTracked {
		t.Fatalf("tracked %d albums, bound is %d", tracked, kindPrewarmMaxTracked)
	}
	mu.Lock()
	if n != kindPrewarmMaxTracked {
		t.Fatalf("calls = %d, want %d (full map drops new albums until entries age out)", n, kindPrewarmMaxTracked)
	}
	mu.Unlock()
	// Once entries are older than 10 minutes they are pruned and new albums warm.
	now = now.Add(11 * time.Minute)
	p.start(nil, "p", "/ether/job/x", "lib", core.ItemRef("fresh"), track, call)
	time.Sleep(20 * time.Millisecond)
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.last) != 1 {
		t.Fatalf("tracked after pruning = %d, want 1", len(p.last))
	}
}

func TestKindPrewarmConcurrentReadsMakeOneCall(t *testing.T) {
	calls := &prewarmCalls{release: make(chan struct{}), seen: make(chan struct{}, 32)}
	close(calls.release)
	c := &KindCatalog{}
	c.prewarm.call = calls.call
	rec, lib, album, tracks := prewarmFixture(&plugins.KindPrewarmDecl{Route: "/ether/job/resolve-album"})
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c.maybePrewarm(context.Background(), rec, lib, album, tracks)
		}()
	}
	wg.Wait()
	time.Sleep(50 * time.Millisecond)
	if n := calls.count(); n != 1 {
		t.Fatalf("16 concurrent reads made %d calls, want 1", n)
	}
}

func TestKindPrewarmErrorAndPanicDoNotAffectTheRead(t *testing.T) {
	for name, call := range map[string]func(context.Context, string, plugins.Request) (plugins.Response, error){
		"error": func(context.Context, string, plugins.Request) (plugins.Response, error) {
			return plugins.Response{}, errors.New("plugin down")
		},
		"panic": func(context.Context, string, plugins.Request) (plugins.Response, error) {
			panic("plugin bug")
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := &KindCatalog{}
			c.prewarm.call = call
			rec, lib, album, tracks := prewarmFixture(&plugins.KindPrewarmDecl{Route: "/ether/job/resolve-album"})
			c.maybePrewarm(context.Background(), rec, lib, album, tracks)
			time.Sleep(30 * time.Millisecond)
			c.prewarm.mu.Lock()
			running := c.prewarm.running
			c.prewarm.mu.Unlock()
			if running != 0 {
				t.Fatalf("in-flight count = %d after the call ended", running)
			}
		})
	}
}

func TestKindPrewarmFollowsShutdownAndSkipsRestrictedViewers(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	returned := make(chan error, 1)
	started := make(chan struct{})
	c := &KindCatalog{syncCtx: parent}
	c.prewarm.call = func(ctx context.Context, _ string, _ plugins.Request) (plugins.Response, error) {
		if core.CatalogViewerID(ctx) != 0 {
			t.Error("warm-up call carries the viewer")
		}
		close(started)
		<-ctx.Done()
		returned <- ctx.Err()
		return plugins.Response{}, ctx.Err()
	}
	rec, lib, album, tracks := prewarmFixture(&plugins.KindPrewarmDecl{Route: "/ether/job/resolve-album"})
	viewer := &core.User{ID: 7}
	c.maybePrewarm(core.WithCatalogViewer(context.Background(), viewer), rec, lib, album, tracks)
	<-started
	cancel()
	select {
	case err := <-returned:
		if err == nil {
			t.Fatal("call ended without a cancellation error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("call did not stop when the parent context was cancelled")
	}

	restricted := &core.User{ID: 8, MaxContentRating: "PG"}
	other := core.KindItem{Ref: core.ItemRef("a9"), ID: "a9", Level: "album"}
	c.prewarm.call = func(context.Context, string, plugins.Request) (plugins.Response, error) {
		t.Error("restricted viewer started a warm-up")
		return plugins.Response{}, nil
	}
	c.maybePrewarm(core.WithCatalogViewer(context.Background(), restricted), rec, lib, other, tracks)
	time.Sleep(20 * time.Millisecond)
}
