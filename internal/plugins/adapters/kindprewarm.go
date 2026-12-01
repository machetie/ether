package adapters

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/pluginitems"
	"github.com/braedonsaunders/ether/internal/plugins"
)

const (
	// kindPrewarmEvery is the least time between warm-up calls for one album.
	kindPrewarmEvery = 10 * time.Minute
	// kindPrewarmTimeout bounds one warm-up call.
	kindPrewarmTimeout = 90 * time.Second
	// kindPrewarmMaxRunning bounds warm-up calls in flight; more are dropped.
	kindPrewarmMaxRunning = 2
	// kindPrewarmMaxTracked bounds the albums remembered for the interval.
	kindPrewarmMaxTracked = 512
)

// kindPrewarmer tells a kind plugin that an album was opened, in the
// background, for kinds that declare prewarm. The zero value is ready to use.
type kindPrewarmer struct {
	mu      sync.Mutex
	last    map[core.ItemRef]time.Time
	running int

	// now and call are test seams; nil means time.Now and the manager.
	now  func() time.Time
	call func(context.Context, string, plugins.Request) (plugins.Response, error)
}

// maybePrewarm posts the album's first track to the kind's prewarm route when
// the kind declares one, the parent is a music album and the album was not
// warmed in the last 10 minutes. It never blocks the caller and ignores the
// answer: playback and the viewer's request do not depend on it.
func (c *KindCatalog) maybePrewarm(ctx context.Context, rec pluginitems.KindRecord, lib core.Library, parent core.KindItem, children []core.KindItem) {
	decl := rec.Decl.Prewarm
	if c == nil || decl == nil || len(children) == 0 || parent.Playable {
		return
	}
	// A viewer with a rating cap or section limits does not start warm-up work.
	if core.CatalogViewerRestricted(ctx) {
		return
	}
	class, role := pluginitems.ResolveMediaClassAndRole(parent.Level, rec.Decl, lib.Present)
	if class != core.MediaClassMusic || role != core.MediaRoleAlbum {
		return
	}
	first := children[0]
	if !first.Playable || first.Unavailable != nil {
		return
	}
	call := c.prewarm.call
	if call == nil {
		if c.mgr == nil {
			return
		}
		call = c.mgr.Call
	}
	c.prewarm.start(c.syncCtx, rec.PluginID, decl.Route, lib.Key, parent.Ref, first, call)
}

func (p *kindPrewarmer) start(parent context.Context, pluginID, route, libraryKey string, album core.ItemRef, track core.KindItem, call func(context.Context, string, plugins.Request) (plugins.Response, error)) {
	body, err := json.Marshal(core.KindResolveRequest{LibraryKey: libraryKey, Item: track})
	if err != nil {
		return
	}
	now := time.Now
	if p.now != nil {
		now = p.now
	}
	at := now()
	p.mu.Lock()
	if p.running >= kindPrewarmMaxRunning {
		p.mu.Unlock()
		return
	}
	if t, ok := p.last[album]; ok && at.Sub(t) < kindPrewarmEvery {
		p.mu.Unlock()
		return
	}
	if p.last == nil {
		p.last = make(map[core.ItemRef]time.Time)
	}
	if len(p.last) >= kindPrewarmMaxTracked {
		for ref, t := range p.last {
			if at.Sub(t) >= kindPrewarmEvery {
				delete(p.last, ref)
			}
		}
		if len(p.last) >= kindPrewarmMaxTracked {
			p.mu.Unlock()
			return
		}
	}
	p.last[album] = at
	p.running++
	p.mu.Unlock()

	// The call outlives the viewer's request but follows shutdown: it hangs
	// off the catalog's long-lived context and carries no viewer or client.
	if parent == nil {
		parent = context.Background()
	}
	bg := plugins.WithBackgroundCall(parent)
	go func() {
		defer func() {
			_ = recover() // a failing warm-up must never take the server down
			p.mu.Lock()
			p.running--
			p.mu.Unlock()
		}()
		callCtx, cancel := context.WithTimeout(bg, kindPrewarmTimeout)
		defer cancel()
		_, _ = call(callCtx, pluginID, plugins.Request{
			PluginID: pluginID,
			Method:   http.MethodPost,
			Path:     route,
			Headers:  map[string]string{"content-type": "application/json"},
			Body:     body,
		})
	}()
}
