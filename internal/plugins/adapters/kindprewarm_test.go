package adapters

import (
	"context"
	"encoding/json"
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
