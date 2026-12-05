package adapters

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/braedonsaunders/ether/internal/archive"
	"github.com/braedonsaunders/ether/internal/blobcache"
	"github.com/braedonsaunders/ether/internal/config"
	"github.com/braedonsaunders/ether/internal/contentrating"
	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/debrid"
	"github.com/braedonsaunders/ether/internal/frontend"
	"github.com/braedonsaunders/ether/internal/kindstream"
	"github.com/braedonsaunders/ether/internal/libraries"
	"github.com/braedonsaunders/ether/internal/logredact"
	"github.com/braedonsaunders/ether/internal/newznab"
	"github.com/braedonsaunders/ether/internal/nzb"
	"github.com/braedonsaunders/ether/internal/pluginitems"
	"github.com/braedonsaunders/ether/internal/plugins"
	"github.com/braedonsaunders/ether/internal/plugins/wasm"
	"github.com/braedonsaunders/ether/internal/releasehealth"
	"github.com/braedonsaunders/ether/internal/releaseparse"
	"github.com/braedonsaunders/ether/internal/resolver"
)

// maxRecentSourceCandidates bounds category-only recent-release searches
// (empty query with category set) to the newest 100 candidates.
const maxRecentSourceCandidates = 100

// DebridSourceBackend is the subset of debrid.Service used by KindResolver for
// host-mediated debrid cache checks and torrent acquisition.
type DebridSourceBackend interface {
	CheckCached(ctx context.Context, hashes []string) (map[string]bool, bool)
	Acquire(ctx context.Context, rel core.Release) ([]byte, error)
	ListReleaseFiles(ctx context.Context, rel core.Release) ([]core.ReleaseFile, error)
}

type debridCachedByBackend interface {
	CheckCachedBy(ctx context.Context, hashes []string) (map[string][]core.DebridServiceRef, bool)
}

type debridKnownCachedByBackend interface {
	KnownCachedBy(hash string, hintKinds []string) []core.DebridServiceRef
}

type debridServiceRefBackend interface {
	ServiceRef(id, kind string) (core.DebridServiceRef, bool)
}

type debridDownloadQueuer interface {
	QueueDownload(ctx context.Context, rel core.Release) ([]byte, error)
}

type debridConfigBackend interface {
	Config() config.Debrid
}

const (
	maxKindQueueAttempts      = 3
	defaultDebridPrepareRetry = 5 * time.Second
)

type releaseQueueModeKey struct{}

func withReleaseQueueMode(ctx context.Context) context.Context {
	return context.WithValue(ctx, releaseQueueModeKey{}, true)
}

func withoutReleaseQueueMode(ctx context.Context) context.Context {
	return context.WithValue(ctx, releaseQueueModeKey{}, false)
}

func isReleaseQueueMode(ctx context.Context) bool {
	v, _ := ctx.Value(releaseQueueModeKey{}).(bool)
	return v
}

const (
	maxKindCandidateCacheEntries = 512
	defaultKindCandidateCacheTTL = 15 * time.Minute
)

// KindResolverDeps configures a KindResolver.
type KindResolverDeps struct {
	Manager    *plugins.Manager
	Libraries  *libraries.Service
	Items      *pluginitems.Service
	Blobs      *blobcache.Cache
	Catalog    *KindCatalog
	Indexer    core.Indexer
	PluginNZBs PluginNZBStore
	// Sources, when set, accounts plugin-release opens (#792) against the
	// source plugin's grab limits.
	Sources       *StreamSources
	Resolver      *resolver.Service
	Debrid        DebridSourceBackend
	Engine        core.Engine
	UsenetServing func() bool
	// KindKeyHeld reports whether a playback session holds the RatingKey. The
	// lossy-winner release waits until no session holds the part.
	KindKeyHeld func(core.RatingKey) bool
	Now         func() time.Time
	HTTP        *http.Client
	Authorize   func(ctx context.Context, viewer *core.Viewer, key core.RatingKey) error
	ProbeCache  MediaProbeCache
	ProbeStream func(ctx context.Context, inputURL string) (*core.MediaInfo, error)
	Logger      *slog.Logger
	// Optional release-open budget overrides (0 uses sensible production defaults).
	NZBFetchTimeout      time.Duration
	EngineOpenTimeout    time.Duration
	CandidateOpenTimeout time.Duration
	// PreparingWait bounds how long an open waits server-side while a
	// plugin's staged resolve answers pending (W348); 0 answers preparing
	// at once. The app sets DefaultKindPreparingWait.
	PreparingWait time.Duration
}

const (
	defaultKindNZBFetchTimeout      = 20 * time.Second
	defaultKindEngineOpenTimeout    = 25 * time.Second
	defaultKindCandidateOpenTimeout = 30 * time.Second
	speculativeSourceBudgetCooloff  = 5 * time.Minute
	kindDetailMissCooloff           = 5 * time.Minute
)

type resolveFlightKey struct {
	ref        core.ItemRef
	part       int
	source     string
	background bool
	variant    string
}

type kindResolveResult struct {
	sources         []core.PlayableSource
	pendingFallback func() error
}

type resolveFlight struct {
	search  *resolveSearchState
	done    chan struct{}
	cancel  context.CancelFunc
	result  kindResolveResult
	err     error
	keep    bool
	expires time.Time

	// pluginID, play and upgrade let the upgrade driver see whether a press
	// of the plugin is resolving (see playFlightInFlight).
	pluginID string
	play     bool
	upgrade  bool
}

type cachedKindCandidates struct {
	sources   []core.PlayableSource
	expiresAt time.Time
	storedAt  time.Time
}

// KindResolver implements frontend.KindStreams and frontend.KindPartStreams for
// plugin content kinds and supplies the host-side ResolveSources callback for
// plugins.KindBackends.
type KindResolver struct {
	mgr                  *plugins.Manager
	libs                 *libraries.Service
	items                *pluginitems.Service
	blobs                *blobcache.Cache
	catalog              *KindCatalog
	indexer              core.Indexer
	pluginNZBs           PluginNZBStore
	sources              *StreamSources
	resolver             *resolver.Service
	debrid               DebridSourceBackend
	engine               core.Engine
	usenetServing        func() bool
	keyHeld              func(core.RatingKey) bool
	now                  func() time.Time
	http                 *http.Client
	authorize            func(ctx context.Context, viewer *core.Viewer, key core.RatingKey) error
	probeCache           MediaProbeCache
	probeStream          func(ctx context.Context, inputURL string) (*core.MediaInfo, error)
	backoff              *kindstream.HostBackoff
	log                  *slog.Logger
	nzbFetchTimeout      time.Duration
	engineOpenTimeout    time.Duration
	candidateOpenTimeout time.Duration
	preparingWait        time.Duration

	unitMu    sync.Mutex
	unitGates map[resolveUnitKey]*resolveUnitGate

	flightMu     sync.Mutex
	flights      map[resolveFlightKey]*resolveFlight
	flightClosed bool
	flightWG     sync.WaitGroup

	// upgrader runs the background asks that follow a provisional winner.
	upgrader kindUpgrader

	candMu          sync.Mutex
	candCache       map[resolveFlightKey]cachedKindCandidates
	detailMissUntil map[resolveFlightKey]time.Time

	specBudgetMu    sync.Mutex
	specBudgetUntil map[string]time.Time

	usenetVerdicts *resolver.UsenetVerdictCache
	grabRejects    kindGrabRejects

	streamMu           sync.Mutex
	streamSearches     map[string]*streamSearchSession
	streamClosed       bool
	streamMaxPerPlugin int
	streamMaxGlobal    int
	streamIdleTTL      time.Duration
	streamFirstPollTTL time.Duration
	streamMaxWait      time.Duration
	streamCeiling      time.Duration
	streamWG           sync.WaitGroup

	sourceFlightMu      sync.Mutex
	sourceFlights       map[string]*sourceWorkFlight
	sourceFlightsClosed bool
	sourceFlightWG      sync.WaitGroup
	detachedListings    map[string]int // new detached release_files flights per plugin, under sourceFlightMu

	releaseFilesMu    sync.Mutex
	releaseFilesCache map[string]cachedReleaseFiles
	sourceHandoffs    map[string]sourceHandoffEntry

	progressMu      sync.Mutex
	resolveProgress map[resolveFlightKey]*resolveProgressEntry

	// refused remembers sources the host refused with ErrPluginAnswer so the
	// next open of the item asks the plugin to leave them out.
	refused refusedSources
}

var (
	_ frontend.KindStreams     = (*KindResolver)(nil)
	_ frontend.KindPartStreams = (*KindResolver)(nil)
)

func defaultKindHTTPClient() *http.Client {
	if dt, ok := http.DefaultTransport.(*http.Transport); ok && dt != nil {
		tr := dt.Clone()
		tr.ResponseHeaderTimeout = 30 * time.Second
		return &http.Client{Transport: tr}
	}
	return &http.Client{}
}

// NewKindResolver constructs a KindResolver.
func NewKindResolver(deps KindResolverDeps) *KindResolver {
	log := deps.Logger
	if log == nil {
		log = slog.Default()
	}
	hc := deps.HTTP
	if hc == nil {
		hc = defaultKindHTTPClient()
	}
	nowFn := deps.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	nzbFetchTimeout := deps.NZBFetchTimeout
	if nzbFetchTimeout <= 0 {
		nzbFetchTimeout = defaultKindNZBFetchTimeout
	}
	engineOpenTimeout := deps.EngineOpenTimeout
	if engineOpenTimeout <= 0 {
		engineOpenTimeout = defaultKindEngineOpenTimeout
	}
	candidateOpenTimeout := deps.CandidateOpenTimeout
	if candidateOpenTimeout <= 0 {
		candidateOpenTimeout = defaultKindCandidateOpenTimeout
	}
	usenetVerdicts := resolver.NewUsenetVerdictCache()
	if deps.Resolver != nil {
		if shared := deps.Resolver.UsenetVerdicts(); shared != nil {
			usenetVerdicts = shared
		}
	}
	r := &KindResolver{
		mgr:                  deps.Manager,
		libs:                 deps.Libraries,
		items:                deps.Items,
		blobs:                deps.Blobs,
		catalog:              deps.Catalog,
		indexer:              deps.Indexer,
		pluginNZBs:           deps.PluginNZBs,
		sources:              deps.Sources,
		resolver:             deps.Resolver,
		debrid:               deps.Debrid,
		engine:               deps.Engine,
		usenetServing:        deps.UsenetServing,
		keyHeld:              deps.KindKeyHeld,
		usenetVerdicts:       usenetVerdicts,
		now:                  nowFn,
		http:                 hc,
		authorize:            deps.Authorize,
		probeCache:           deps.ProbeCache,
		probeStream:          deps.ProbeStream,
		backoff:              kindstream.NewHostBackoff(),
		log:                  log.With("component", "kindresolver"),
		nzbFetchTimeout:      nzbFetchTimeout,
		engineOpenTimeout:    engineOpenTimeout,
		candidateOpenTimeout: candidateOpenTimeout,
		preparingWait:        deps.PreparingWait,
		flights:              make(map[resolveFlightKey]*resolveFlight),
		candCache:            make(map[resolveFlightKey]cachedKindCandidates),
		detailMissUntil:      make(map[resolveFlightKey]time.Time),
		specBudgetUntil:      make(map[string]time.Time),
		streamSearches:       make(map[string]*streamSearchSession),
	}
	if deps.Manager != nil {
		deps.Manager.OnSync(func(_ context.Context, rec plugins.Record) {
			r.InvalidatePlugin(rec.ID)
		})
		deps.Manager.OnRemove(func(_ context.Context, id string) {
			r.InvalidatePlugin(id)
		})
	}
	return r
}

// InvalidatePlugin cancels any in-flight resolves tied to pluginID's previous
// runtime and evicts its in-memory candidate cache so disabling/re-enabling or
// reloading a plugin starts from a clean slate.
func (r *KindResolver) InvalidatePlugin(pluginID string) {
	if r == nil || pluginID == "" {
		return
	}
	prefix := "pk:" + pluginID + ":"
	var cancels []context.CancelFunc
	r.flightMu.Lock()
	for fk, fl := range r.flights {
		if strings.HasPrefix(string(fk.ref), prefix) {
			delete(r.flights, fk)
			if fl.cancel != nil {
				cancels = append(cancels, fl.cancel)
			}
		}
	}
	r.flightMu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}

	r.candMu.Lock()
	for fk := range r.candCache {
		if strings.HasPrefix(string(fk.ref), prefix) {
			delete(r.candCache, fk)
		}
	}
	for fk := range r.detailMissUntil {
		if strings.HasPrefix(string(fk.ref), prefix) {
			delete(r.detailMissUntil, fk)
		}
	}
	r.candMu.Unlock()

	r.clearPluginResolveProgress(pluginID)
	r.cancelPluginStreamingSearches(pluginID)
}

// OpenKind implements frontend.KindStreams.
func (r *KindResolver) OpenKind(ctx context.Context, viewer *core.Viewer, key core.RatingKey, accept []string) (*frontend.KindMedia, error) {
	return r.OpenKindExcluding(ctx, viewer, key, accept, nil)
}

// ResolveForMatch performs a fresh plugin /resolve call for a playable item
// (clearing any stale cached candidates first) without opening or downloading
// bytes. Used by the owner console's Match action so books and other plugin
// items reach the resolver and indexer search just like playback/reading does.
func (r *KindResolver) ResolveForMatch(ctx context.Context, lib core.Library, rec pluginitems.KindRecord, item core.KindItem, accept []string) ([]core.PlayableSource, error) {
	if r == nil || r.mgr == nil {
		return nil, core.ErrSourceUnavailable
	}
	if item.Unavailable != nil {
		return nil, core.ErrNotAvailable
	}
	lv, _, ok := rec.Decl.Level(item.Level)
	if !ok || !lv.Playable || !item.Playable {
		return nil, nil
	}
	if core.IndexerPurpose(ctx) == core.IndexerPurposeOther {
		ctx = core.WithIndexerPurpose(ctx, core.IndexerPurposePlayback)
	}
	var partIdx *int
	if len(core.ExtractKindItemPartsFromItem(item)) > 0 {
		zero := 0
		partIdx = &zero
	}
	fk := flightKeyForItem(item.Ref, partIdx)
	r.deleteCandidates(fk)
	result, err := r.resolveSourcesFlight(ctx, rec, lib, item, partIdx, "", accept, nil)
	sources := result.sources
	if err == nil && len(sources) > 0 && r.items != nil {
		if _, _, rerr := r.items.GetPartResolution(ctx, item.Ref, partIdx); errors.Is(rerr, core.ErrNotAvailable) {
			_ = r.items.InvalidatePartResolution(ctx, item.Ref, partIdx)
		}
	}
	return sources, err
}

func singlePartIndex(item core.KindItem) (*int, bool) {
	parts := core.ExtractKindItemPartsFromItem(item)
	switch len(parts) {
	case 0:
		return nil, true
	case 1:
		zero := 0
		return &zero, true
	default:
		return nil, false
	}
}

func (r *KindResolver) projectedTitle(ctx context.Context, item core.KindItem, rec pluginitems.KindRecord, lib core.Library) *core.Title {
	var resolve pluginitems.TextResolver
	if r != nil && r.mgr != nil {
		resolve = r.mgr.ResolveTextFunc(ctx, rec.PluginID, "")
	}
	t := pluginitems.ProjectWithText(item, rec.Decl, lib.Present, resolve, lib.CardShape)
	if (t.Type == core.TypeEpisode || t.Type == core.TypeSeason) && item.ParentID != "" {
		cur := item.ParentID
		for depth := range 8 {
			parent, _, err := r.items.GetByRef(ctx, core.NewItemRef(rec.PluginID, rec.KindKey, cur))
			if err != nil {
				break
			}
			// The immediate parent of an episode in a three-level kind is its
			// season container: carry its number and name.
			if depth == 0 && t.Type == core.TypeEpisode && parent.ParentID != "" {
				if t.Season == 0 {
					t.Season = parent.Index
				}
				if t.SeasonTitle == "" {
					t.SeasonTitle = parent.Title
				}
				if t.ParentKey == 0 {
					t.ParentKey = parent.Key
					t.ParentTitle = parent.Title
				}
			}
			if parent.ParentID == "" {
				t.ShowKey = parent.Key
				t.ShowTitle = parent.Title
				break
			}
			cur = parent.ParentID
		}
	}
	return &t
}

func (r *KindResolver) openSingleSource(ctx context.Context, rec pluginitems.KindRecord, lib core.Library, item core.KindItem, partIdx *int, targetSrc core.PlayableSource, allowQueue bool, pendingFallback func() error, candidates []core.PlayableSource) (_ *frontend.KindMedia, err error) {
	defer func() {
		r.recordKindDecision(ctx, rec.PluginID, item, targetSrc, candidates, false, err)
	}()
	ksDeps := r.kindstreamDeps(ctx, rec, lib, item, partIdx, nil)
	bs, err := kindstream.Open(ctx, targetSrc, ksDeps)
	if err != nil {
		r.noteRefused(item, partIdx, targetSrc, err)
		failures := []kindstream.SourceFailure{{Source: targetSrc, Err: err}}
		if pendingErr := r.tryPendingFallback(ctx, pendingFallback, failures, 1); pendingErr != nil {
			return nil, pendingErr
		}
		if allowQueue && isTorrentReleaseSource(targetSrc) && errors.Is(err, core.ErrNotCached) {
			if qbs, _, qerr, settled := r.settleUncachedReleases(ctx, failures, ksDeps); settled {
				if qerr != nil {
					return nil, qerr
				}
				bs, err = qbs, nil
			}
		}
		if err != nil {
			return nil, err
		}
	}
	return r.kindMediaForSource(ctx, rec, item, partIdx, targetSrc, bs), nil
}

func (r *KindResolver) kindMediaForSource(ctx context.Context, rec pluginitems.KindRecord, item core.KindItem, partIdx *int, targetSrc core.PlayableSource, bs kindstream.ByteSource) *frontend.KindMedia {
	parts := r.itemParts(ctx, item)
	var dur time.Duration
	if partIdx != nil && *partIdx < len(parts) {
		bs = withPartDefaults(bs, parts[*partIdx], item.Title)
		if parts[*partIdx].DurationSec > 0 {
			dur = time.Duration(parts[*partIdx].DurationSec * float64(time.Second))
		}
	}
	if dur == 0 && len(parts) <= 1 {
		dur = extractItemDuration(item, rec.Decl)
	}
	if dur == 0 && targetSrc.DurationSec > 0 {
		dur = time.Duration(targetSrc.DurationSec * float64(time.Second))
	}
	rel := r.kindDiagnosticRelease(ctx, targetSrc, item.Title)
	if rel.Size <= 0 {
		rel.Size = bs.Size()
		targetSrc.Size = rel.Size
	}
	if rel.Name == "" {
		rel.Name = firstNonEmpty(bs.Name(), item.Title)
	}
	return &frontend.KindMedia{
		ReaderAt:    bs,
		Closer:      bs,
		Size:        bs.Size(),
		MIME:        bs.MIME(),
		Duration:    dur,
		Name:        bs.Name(),
		Release:     rel,
		MediaSource: unwrapKindMediaSource(bs),
	}
}

func matchPlayableSource(sources []core.PlayableSource, defaultTitle, sourceID string, nowUnix int64) (core.PlayableSource, bool) {
	if sourceID == "" {
		return core.PlayableSource{}, false
	}
	for _, src := range sources {
		if src.ExpiresAt > 0 && nowUnix >= src.ExpiresAt {
			continue
		}
		if src.ID == sourceID {
			return src, true
		}
	}
	for _, src := range sources {
		if src.ExpiresAt > 0 && nowUnix >= src.ExpiresAt {
			continue
		}
		if playableSourceRelease(src, defaultTitle).ID == sourceID {
			return src, true
		}
	}
	return core.PlayableSource{}, false
}

// OpenKindSource opens exactly one plugin kind source by its stable candidate
// release id (a version-slot pick) or PlayableSource.ID. It reuses the
// in-memory and persisted resolution candidate caches so a warm list does not
// re-run the plugin, opens only the matching candidate, and leaves the shared
// default winner untouched. A previously opened NZB can also be reused
// from the vault after the candidate cache expires.
func (r *KindResolver) OpenKindSource(ctx context.Context, viewer *core.Viewer, key core.RatingKey, sourceID string, accept []string) (*frontend.KindMedia, error) {
	ctx = withKindTraceViewer(ctx, viewer)
	ctx = releasehealth.WithPlayback(ctx)
	if r.waitsPreparing(ctx) {
		return r.waitPreparing(ctx, func(ctx context.Context) (*frontend.KindMedia, error) {
			return r.OpenKindSource(ctx, viewer, key, sourceID, accept)
		})
	}
	if r == nil || r.items == nil || r.libs == nil || !key.IsPluginKey() || sourceID == "" {
		return nil, core.ErrNotFound
	}
	if core.IndexerPurpose(ctx) == core.IndexerPurposeOther {
		ctx = core.WithIndexerPurpose(ctx, core.IndexerPurposePlayback)
	}
	var forcedPart *int
	if parentKey, pIdx, isPart := key.PluginPart(); isPart {
		key = parentKey
		idx := pIdx
		forcedPart = &idx
	}
	item, lib, rec, err := r.loadAuthorized(ctx, viewer, key)
	if err != nil {
		return nil, err
	}
	if item.Unavailable != nil {
		return nil, core.ErrNotAvailable
	}
	lv, _, ok := rec.Decl.Level(item.Level)
	if !ok || !lv.Playable || !item.Playable {
		return nil, core.ErrNotAvailable
	}
	var partIdx *int
	if forcedPart != nil {
		parts := r.itemParts(ctx, item)
		if len(parts) > 0 && *forcedPart >= len(parts) {
			return nil, core.ErrNotFound
		}
		partIdx = forcedPart
	} else {
		partIdx, ok = singlePartIndex(item)
		if !ok {
			// Multi-part items expose a single composite sequence, not per-release versions.
			return nil, core.ErrNotAvailable
		}
	}
	if media, err := r.openSavedKindSource(ctx, rec, lib, item, partIdx, sourceID); media != nil || err != nil {
		return media, err
	}

	result, err := r.resolveCandidates(ctx, rec, lib, item, partIdx, accept)
	if err != nil {
		r.recordKindDecision(ctx, rec.PluginID, item, core.PlayableSource{}, nil, false, err)
		return nil, err
	}
	src, matched := matchPlayableSource(result.sources, item.Title, sourceID, r.now().Unix())
	if !matched {
		r.recordKindDecision(ctx, rec.PluginID, item, core.PlayableSource{}, result.sources, false, core.ErrNotAvailable)
		return nil, core.ErrNotAvailable
	}
	return r.openSingleSource(ctx, rec, lib, item, partIdx, src, true, result.pendingFallback, result.sources)
}

// OpenKindPartSource opens exactly one resolver source (and optional zero-based
// part) for a source-scoped frontend adapter stream ticket (#661). It passes
// KindResolveRequest.Source to /resolve, opens only the matching source via
// openSingleSource with no failover to other sources, and leaves the shared
// default winner and candidate caches untouched. A plugin that ignores
// KindResolveRequest.Source still works: Ether picks the source with the
// matching PlayableSource.ID from the response, or returns ErrNotAvailable if
// it is absent.
func (r *KindResolver) OpenKindPartSource(ctx context.Context, viewer *core.Viewer, key core.RatingKey, partIndex *int, sourceID string, accept []string) (*frontend.KindMedia, error) {
	return r.OpenKindPartSourceWithFallback(ctx, viewer, key, partIndex, sourceID, false, accept)
}

// OpenKindPartSourceWithFallback keeps an explicit pick strict by default. A
// preferred pick can fall back within the same authorized leaf and part.
func (r *KindResolver) OpenKindPartSourceWithFallback(ctx context.Context, viewer *core.Viewer, key core.RatingKey, partIndex *int, sourceID string, fallback bool, accept []string) (*frontend.KindMedia, error) {
	ctx = withKindTraceViewer(ctx, viewer)
	ctx = releasehealth.WithPlayback(ctx)
	if r.waitsPreparing(ctx) {
		return r.waitPreparing(ctx, func(ctx context.Context) (*frontend.KindMedia, error) {
			return r.OpenKindPartSourceWithFallback(ctx, viewer, key, partIndex, sourceID, fallback, accept)
		})
	}
	if r == nil || r.items == nil || r.libs == nil || !key.IsPluginKey() || sourceID == "" {
		return nil, core.ErrNotFound
	}
	if partIndex != nil && *partIndex < 0 {
		return nil, core.ErrNotFound
	}
	if core.IndexerPurpose(ctx) == core.IndexerPurposeOther {
		ctx = core.WithIndexerPurpose(ctx, core.IndexerPurposePlayback)
	}
	item, lib, rec, err := r.loadAuthorized(ctx, viewer, key)
	if err != nil {
		return nil, err
	}
	if item.Unavailable != nil {
		return nil, core.ErrNotAvailable
	}
	lv, _, ok := rec.Decl.Level(item.Level)
	if !ok {
		return nil, core.ErrNotFound
	}

	targetItem := item
	var effectivePart *int
	if lv.Playable && item.Playable {
		parts := r.itemParts(ctx, item)
		if partIndex != nil {
			if len(parts) == 0 || *partIndex >= len(parts) {
				return nil, core.ErrNotFound
			}
			idx := *partIndex
			effectivePart = &idx
		} else {
			p, ok := singlePartIndex(item)
			if !ok {
				return nil, core.ErrNotAvailable
			}
			effectivePart = p
		}
	} else {
		if partIndex == nil {
			return nil, core.ErrNotAvailable
		}
		leaves, err := r.collectPlayableLeaves(ctx, rec, item)
		if err != nil {
			return nil, err
		}
		if *partIndex >= len(leaves) {
			return nil, core.ErrNotFound
		}
		targetItem = leaves[*partIndex]
		p, ok := singlePartIndex(targetItem)
		if !ok {
			return nil, core.ErrNotAvailable
		}
		effectivePart = p
	}

	media, err := r.openExactPartSource(ctx, rec, lib, targetItem, effectivePart, sourceID, accept)
	if err == nil || !fallback || ctx.Err() != nil || errors.Is(err, core.ErrPreparing) {
		return media, err
	}
	bs, winner, fallbackErr := r.openItemByteSourceExcluding(ctx, rec, lib, targetItem, effectivePart, accept, []string{sourceID})
	if fallbackErr != nil {
		return nil, fallbackErr
	}
	return r.kindMediaForSource(ctx, rec, targetItem, effectivePart, winner, bs), nil
}

func (r *KindResolver) openExactPartSource(ctx context.Context, rec pluginitems.KindRecord, lib core.Library, targetItem core.KindItem, effectivePart *int, sourceID string, accept []string) (*frontend.KindMedia, error) {
	fk := flightKeyForItemSource(targetItem.Ref, effectivePart, sourceID)
	if cached, ok := r.cachedCandidates(fk); ok {
		if src, matched := matchPlayableSource(cached, targetItem.Title, sourceID, r.now().Unix()); matched {
			km, oerr := r.openSingleSource(ctx, rec, lib, targetItem, effectivePart, src, true, nil, cached)
			if oerr == nil {
				return km, nil
			}
			if ctx.Err() != nil || errors.Is(oerr, core.ErrPreparing) {
				return nil, oerr
			}
		}
		// Cached source expired or went stale upstream: drop and re-resolve once.
		r.deleteCandidates(fk)
	}

	if media, err := r.openSavedKindSource(ctx, rec, lib, targetItem, effectivePart, sourceID); media != nil || err != nil {
		return media, err
	}

	result, err := r.resolveSourcesFlight(ctx, rec, lib, targetItem, effectivePart, sourceID, accept, nil)
	if err != nil {
		r.recordKindDecision(ctx, rec.PluginID, targetItem, core.PlayableSource{}, nil, false, err)
		return nil, err
	}
	src, matched := matchPlayableSource(result.sources, targetItem.Title, sourceID, r.now().Unix())
	if !matched {
		r.recordKindDecision(ctx, rec.PluginID, targetItem, core.PlayableSource{}, result.sources, false, core.ErrNotAvailable)
		return nil, core.ErrNotAvailable
	}
	km, err := r.openSingleSource(ctx, rec, lib, targetItem, effectivePart, src, true, result.pendingFallback, result.sources)
	if err != nil {
		if result.pendingFallback == nil && errors.Is(err, core.ErrPreparing) {
			r.storeCandidates(fk, []core.PlayableSource{src})
		}
		return nil, err
	}
	r.storeCandidates(fk, []core.PlayableSource{src})
	return km, nil
}

// kindVersionTarget identifies the item and part shared by version lookup and
// admission preflight. Composite items have no per-release menu.
func (r *KindResolver) kindVersionTarget(ctx context.Context, viewer *core.Viewer, key core.RatingKey, firstPart bool) (item core.KindItem, lib core.Library, rec pluginitems.KindRecord, part *int, playable bool, err error) {
	parent, index, isPart := key.PluginPart()
	if isPart {
		key = parent
	}
	item, lib, rec, err = r.loadAuthorized(ctx, viewer, key)
	if !isPart && errors.Is(err, core.ErrNotFound) {
		if stored, parent, _, partErr := r.items.GetPartByKey(ctx, key); partErr == nil {
			index, isPart = stored.PartIndex, true
			item, lib, rec, err = r.loadAuthorized(ctx, viewer, parent.Key)
		}
	}
	if err != nil || item.Unavailable != nil {
		return
	}
	level, _, ok := rec.Decl.Level(item.Level)
	if !ok || !level.Playable || !item.Playable {
		return
	}
	if isPart {
		parts := r.itemParts(ctx, item)
		if len(parts) > 0 && index >= len(parts) {
			err = core.ErrNotFound
			return
		}
		if index < len(parts) && parts[index].FileIndex != nil && *parts[index].FileIndex >= 0 {
			if src, _ := r.cachedPartParentSource(ctx, item); src != nil {
				return // the resolved parent supplies this file
			}
		}
		part, playable = &index, true
		return
	}
	part, playable = singlePartIndex(item)
	if !playable && firstPart {
		// A whole multi-part item opens part zero before the rest of the
		// sequence is read on demand.
		zero := 0
		part, playable = &zero, true
	}
	return
}

// AwaitKindSource prepares a playable leaf without opening bytes or creating a
// session. If the opener can try the saved winner, defer the search until it
// needs alternatives. Otherwise carry the resolve result into the opener.
func (r *KindResolver) AwaitKindSource(ctx context.Context, viewer *core.Viewer, key core.RatingKey, accept []string) (context.Context, error) {
	ctx = withKindTraceViewer(ctx, viewer)
	if r == nil || r.items == nil || r.libs == nil || viewer == nil || !key.IsPluginKey() {
		return ctx, core.ErrNotFound
	}
	item, lib, rec, part, playable, err := r.kindVersionTarget(ctx, viewer, key, true)
	if err != nil || !playable {
		return ctx, err
	}
	// A replay reopens the saved winner instead of searching again (W415).
	// Resolving first only revived the saved row and was then ignored by the
	// open, so skip it; the open falls back to a fresh resolve if it fails.
	if src, ok := r.reopenableSavedWinner(ctx, item, part); ok {
		if r.log != nil {
			r.log.Debug("deferring kind resolve for saved winner",
				"plugin", rec.PluginID,
				"item", item.ID,
				"source", logredact.Source(src.ID),
			)
		}
		return ctx, nil
	}
	playCtx := core.WithoutLocalResponse(core.WithIndexerPurpose(ctx, core.IndexerPurposePlayback))
	result, err := r.resolveCandidates(playCtx, rec, lib, item, part, accept)
	if err != nil {
		r.recordKindDecision(playCtx, rec.PluginID, item, core.PlayableSource{}, nil, false, err)
		return ctx, err
	}
	return context.WithValue(ctx, kindOpenResultKey{flightKeyForItem(item.Ref, part)}, kindOpenOutcome{result: result}), nil
}

// KindVersions lists the playable version menu of a plugin kind item in the
// W152 shape: index 0 is the synthetic Auto slot (backed by the viewer's
// remembered choice when matched, else the plugin's first source), followed by
// every distinct /resolve source as an explicit row, Auto's pick included.
// When allowResolve is false or ctx carries LocalResponse, only cached
// candidates are inspected and the plugin's /resolve endpoint is never called.
func (r *KindResolver) KindVersions(ctx context.Context, viewer *core.Viewer, key core.RatingKey, accept []string, allowResolve bool) ([]core.ReleaseVariant, error) {
	ctx = withKindTraceViewer(ctx, viewer)
	if r == nil || r.items == nil || r.libs == nil || viewer == nil || !key.IsPluginKey() {
		return nil, core.ErrNotFound
	}
	item, lib, rec, partIdx, playable, err := r.kindVersionTarget(ctx, viewer, key, false)
	if err != nil || !playable {
		return nil, err
	}
	fk := flightKeyForItem(item.Ref, partIdx)
	speculative := core.SpeculativeIndexerWork(ctx)
	if allowResolve && core.CachedIndexerSearch(ctx) && !core.LocalResponse(ctx) {
		// A plugin can persist its own misses across tracks and requests.
		// Cache-only indexer work cannot establish that a release is missing.
		if plugin, err := r.mgr.Get(ctx, rec.PluginID); err == nil {
			switch plugin.Manifest.EffectiveEther().Permissions.Sources {
			case "search", "acquire":
				allowResolve = false
			}
		}
	}
	var sources []core.PlayableSource
	if allowResolve && !core.LocalResponse(ctx) {
		if speculative {
			if cached, hit, cerr := r.cachedCandidatesFor(ctx, item, partIdx); hit || cerr != nil {
				sources, err = cached, cerr
			} else if r.detailMissActive(fk) {
				return nil, nil
			} else {
				sources, err = r.resolveCandidateList(ctx, rec, lib, item, partIdx, accept)
				if ctx.Err() == nil && (err != nil || len(sources) == 0) {
					r.noteDetailMiss(fk)
				}
			}
		} else {
			sources, err = r.resolveCandidateList(ctx, rec, lib, item, partIdx, accept)
		}
	} else {
		var hit bool
		sources, hit, err = r.cachedCandidatesFor(ctx, item, partIdx)
		if !hit && err == nil {
			return nil, nil
		}
	}
	if err != nil {
		if !speculative && (errors.As(err, new(*core.IndexersPausedError)) ||
			(allowResolve && core.IndexerPurpose(ctx) == core.IndexerPurposePlayback)) {
			return nil, err
		}
		if (speculative && errors.Is(err, core.ErrBudgetExhausted)) ||
			errors.Is(err, core.ErrKindCandidatesRejected) ||
			errors.Is(err, core.ErrNotAvailable) || errors.Is(err, core.ErrPreparing) || errors.Is(err, core.ErrSourceUnavailable) {
			return nil, nil
		}
		return nil, err
	}
	itemDur := extractItemDuration(item, rec.Decl)
	nowUnix := r.now().Unix()
	type entry struct {
		variant   core.ReleaseVariant
		source    core.PlayableSource
		localPath string
	}
	entries := make([]entry, 0, len(sources))
	seen := make(map[string]bool, len(sources))
	rejectedLocal := false
	for _, src := range sources {
		if src.ExpiresAt > 0 && nowUnix >= src.ExpiresAt {
			continue
		}
		var localPath string
		if strings.EqualFold(strings.TrimSpace(src.Pattern), kindstream.PatternFile) {
			local := &StreamSources{mgr: r.mgr}
			resolved, fi, err := local.validateLocalFile(ctx, rec.PluginID, src.Path)
			if errors.Is(err, plugins.ErrPermissionDenied) {
				rejectedLocal = true
				continue
			}
			if err != nil {
				return nil, err
			}
			localPath = resolved
			src.Size = fi.Size()
		}
		rel := playableSourceRelease(src, item.Title)
		if rel.ID == "" || seen[rel.ID] {
			continue
		}
		seen[rel.ID] = true
		variant := r.kindVariantFor(src, rel, itemDur)
		if info, ok := r.cachedSourceProbe(rec.PluginID, src, "", src.Size); ok {
			variant.Info = info
			variant.Release.Info.Stereo3D = releaseparse.StereoLayout(rel, "", info)
			if video := info.Video(); video != nil && video.Stereo3D != "" {
				variant.Label = releaseparse.VersionLabelFromMedia(variant.Release, info)
			}
		}
		if localPath != "" {
			labelLocalKindVariant(&variant)
		}
		entries = append(entries, entry{variant: variant, source: src, localPath: localPath})
	}
	if rejectedLocal {
		r.invalidateLocalCandidates(ctx, item.Ref, partIdx)
	}
	if len(entries) == 0 {
		return nil, nil
	}

	isStereo := func(e entry) bool {
		return releaseparse.IsStereo(releaseparse.StereoLayout(e.variant.Release, "", e.variant.Info))
	}
	autoIdx := slices.IndexFunc(entries, func(e entry) bool { return !isStereo(e) })
	autoRemembered := false
	if r.resolver != nil {
		title := r.projectedTitle(ctx, item, rec, lib)
		rels := make([]core.Release, len(entries))
		for i, e := range entries {
			rels[i] = e.variant.Release
		}
		if idx, _ := r.resolver.MatchViewerChoice(viewer.ID, title, rels); idx >= 0 && !isStereo(entries[idx]) {
			autoIdx = idx
			autoRemembered = true
		}
	}

	// An interactive version request can read the selected local file's
	// header when playback hasn't recorded its dimensions yet.
	autoEntry := core.ReleaseVariant{Availability: core.VersionUnavailable}
	if autoIdx >= 0 {
		pick := &entries[autoIdx]
		if pick.localPath != "" && pick.variant.Info.Estimated && allowResolve &&
			!core.LocalResponse(ctx) && !speculative && !core.IsBackgroundCheck(ctx) {
			local := &StreamSources{mgr: r.mgr}
			if f, err := local.openGrantedLocalFile(ctx, rec.PluginID, pick.localPath); err == nil {
				bs := &kindLocalFile{File: f, size: pick.source.Size, mime: pick.source.MIME}
				info, err := r.probeOpenByteSource(ctx, rec.PluginID, pick.source, "", bs)
				_ = bs.Close()
				if err == nil && info != nil {
					pick.variant.Info = *info
					labelLocalKindVariant(&pick.variant)
				}
			}
		}
		if !isStereo(*pick) {
			autoEntry = pick.variant
		} else {
			autoRemembered = false
			autoIdx = slices.IndexFunc(entries, func(e entry) bool { return !isStereo(e) })
			if autoIdx >= 0 {
				autoEntry = entries[autoIdx].variant
			}
		}
	}
	autoLabel := "Auto"
	if lbl := strings.TrimSpace(autoEntry.Label); lbl != "" {
		autoLabel = "Auto · " + lbl
	}
	capLen := min(len(entries)+1, core.MaxVariants)
	variants := make([]core.ReleaseVariant, 0, capLen)
	variants = append(variants, core.ReleaseVariant{
		ID:               core.KindAutoVersionID,
		Label:            autoLabel,
		Edition:          autoEntry.Edition,
		Auto:             true,
		Remembered:       autoRemembered,
		Availability:     autoEntry.Availability,
		AvailabilityNote: autoEntry.AvailabilityNote,
		Release:          autoEntry.Release,
		Info:             autoEntry.Info,
	})
	// Every source, Auto's current pick included, stays its own explicit
	// row: picking it forces that release, while Auto keeps failing over
	// (a 4K pick whose articles are gone must not hide the 4K choice).
	for _, e := range entries {
		if len(variants) >= core.MaxVariants {
			break
		}
		variants = append(variants, e.variant)
	}
	if autoIdx >= len(variants)-1 && len(variants) == core.MaxVariants {
		// A remembered pick past the menu bound keeps its explicit row.
		variants[len(variants)-1] = entries[autoIdx].variant
	}
	return variants, nil
}

// labelLocalKindVariant updates the label from probed picture facts.
func labelLocalKindVariant(v *core.ReleaseVariant) {
	info := &v.Release.Info
	info.Stereo3D = releaseparse.StereoLayout(v.Release, "", v.Info)
	if video := v.Info.Video(); video != nil && !v.Info.Estimated {
		info.Height = core.ResolutionTier(video.Width, video.Height)
		info.VideoCodec = video.Codec
		info.DolbyVision = video.DolbyVision
		info.HDR10 = video.ColorTransfer == "smpte2084" || video.ColorTransfer == "arib-std-b67"
	}
	v.Label = releaseparse.VersionLabel(v.Release, v.Info.Size)
}

// kindVariantFor projects one plugin /resolve source into a ReleaseVariant
// whose ID is the source's stable release id, carrying estimated media metadata
// until the source is probed.
func (r *KindResolver) kindVariantFor(src core.PlayableSource, rel core.Release, itemDur time.Duration) core.ReleaseVariant {
	size := rel.Size
	if size <= 0 {
		size = src.Size
	}
	dur := itemDur
	if src.DurationSec > 0 {
		dur = time.Duration(src.DurationSec * float64(time.Second))
	}
	path := src.Path
	if path == "" && src.Release != nil {
		path = firstNonEmpty(src.Release.File, src.Release.FileHint)
	}
	if path == "" && src.Container != nil {
		path = src.Container.Member
	}
	if path == "" {
		if u, err := url.Parse(src.URL); err == nil {
			path = u.Path
		}
	}
	audioContainer, audioCodec := core.AudioFileHint(firstNonEmpty(path, rel.Name))
	mime, _, _ := strings.Cut(strings.ToLower(strings.TrimSpace(src.MIME)), ";")
	switch strings.TrimSpace(mime) {
	case "audio/flac", "audio/x-flac":
		audioContainer, audioCodec = "flac", "flac"
	case "audio/mpeg":
		audioContainer, audioCodec = "mp3", "mp3"
	case "audio/opus":
		audioContainer, audioCodec = "ogg", "opus"
	case "audio/alac", "audio/x-alac":
		audioContainer, audioCodec = "mp4", "alac"
	case "audio/ogg":
		audioContainer = "ogg"
	}
	info := core.MediaInfo{
		Container: kindContainerFromMIME(src.MIME, firstNonEmpty(rel.Name, path)),
		Duration:  dur,
		Size:      size,
		Estimated: true,
	}
	if size > 0 && dur > 0 {
		if sec := int64(dur / time.Second); sec > 0 {
			info.BitrateKbps = int((size * 8) / sec / 1000)
		}
	}
	if audioContainer != "" {
		info.Container = audioContainer
	} else if rel.Info.Height > 0 || rel.Info.VideoCodec != "" {
		w := 0
		if rel.Info.Height > 0 {
			w = (rel.Info.Height * 16) / 9
		}
		vs := core.StreamInfo{
			Index:       0,
			Type:        "video",
			Codec:       firstNonEmpty(rel.Info.VideoCodec, "h264"),
			Width:       w,
			Height:      rel.Info.Height,
			DolbyVision: rel.Info.DolbyVision,
		}
		if rel.Info.HDR10 || rel.Info.DolbyVision {
			vs.ColorTransfer = "smpte2084"
		}
		info.Streams = append(info.Streams, vs)
	}
	if audioCodec = firstNonEmpty(audioCodec, rel.Info.AudioCodec); audioCodec != "" {
		info.Streams = append(info.Streams, core.StreamInfo{
			Index:    len(info.Streams),
			Type:     "audio",
			Codec:    audioCodec,
			Channels: kindChannelsFromString(rel.Info.Channels),
		})
	}
	avail := core.VersionFetch
	availNote := ""
	switch strings.ToLower(strings.TrimSpace(src.Pattern)) {
	case "file":
		avail = core.VersionInstant
	case "range", "direct", "download", "container":
		if src.BlobRef != "" {
			avail = core.VersionInstant
		} else {
			avail = core.VersionCached
		}
	case kindstream.PatternRelease:
		if src.Release != nil && src.Release.Candidate != nil && src.Release.Candidate.Cached {
			avail = core.VersionCached
		} else if rel.Protocol == core.ProtocolTorrent {
			avail = core.VersionFetch
			availNote = "May need to fetch before playback"
		}
	}
	labelRelease := rel
	labelRelease.Info.AudioCodec = audioCodec
	return core.ReleaseVariant{
		ID:               rel.ID,
		Label:            releaseparse.VersionLabel(labelRelease, size),
		Edition:          rel.Info.Edition,
		Availability:     avail,
		AvailabilityNote: availNote,
		Release:          rel,
		Info:             info,
	}
}

func kindContainerFromMIME(mime, name string) string {
	m := strings.ToLower(strings.TrimSpace(mime))
	if semi := strings.IndexByte(m, ';'); semi >= 0 {
		m = strings.TrimSpace(m[:semi])
	}
	switch m {
	case "video/x-matroska", "audio/x-matroska":
		return "mkv"
	case "video/mp4", "audio/mp4":
		return "mp4"
	case "video/webm", "audio/webm":
		return "webm"
	case "video/mp2t":
		return "mpegts"
	case "video/quicktime":
		return "mov"
	}
	switch strings.ToLower(filepath.Ext(strings.TrimSpace(name))) {
	case ".mkv":
		return "mkv"
	case ".mp4", ".m4v", ".m4a":
		return "mp4"
	case ".webm":
		return "webm"
	case ".ts", ".m2ts":
		return "mpegts"
	case ".mov":
		return "mov"
	}
	return ""
}

func kindChannelsFromString(ch string) int {
	switch strings.TrimSpace(ch) {
	case "7.1":
		return 8
	case "6.1":
		return 7
	case "5.1":
		return 6
	case "5.0":
		return 5
	case "2.0":
		return 2
	case "1.0":
		return 1
	default:
		return 2
	}
}

func kindReleaseSource(raw string) core.Source {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "remux":
		return core.SourceRemux
	case "bluray", "blu-ray", "bdrip", "disc":
		return core.SourceBluRay
	case "web-dl", "webdl", "web":
		return core.SourceWEBDL
	case "webrip":
		return core.SourceWEBRip
	case "hdtv":
		return core.SourceHDTV
	case "dvd", "dvdrip":
		return core.SourceDVD
	default:
		return core.SourceUnknown
	}
}

// OpenKindExcluding opens a plugin kind item while excluding already-tried
// candidate release IDs (for mid-stream playback failover). Replacement
// candidates come from the stored candidate list of the same kind resolve,
// falling back to a fresh plugin re-resolve when exhausted or expired, and
// respecting provider backoff.
func (r *KindResolver) OpenKindExcluding(ctx context.Context, viewer *core.Viewer, key core.RatingKey, accept, exclude []string) (*frontend.KindMedia, error) {
	ctx = withKindTraceViewer(ctx, viewer)
	ctx = releasehealth.WithPlayback(ctx)
	if r.waitsPreparing(ctx) {
		return r.waitPreparing(ctx, func(ctx context.Context) (*frontend.KindMedia, error) {
			return r.OpenKindExcluding(ctx, viewer, key, accept, exclude)
		})
	}
	if r == nil || r.items == nil || r.libs == nil || !key.IsPluginKey() {
		return nil, core.ErrNotFound
	}
	if core.IndexerPurpose(ctx) == core.IndexerPurposeOther {
		ctx = core.WithIndexerPurpose(ctx, core.IndexerPurposePlayback)
	}
	if parentKey, partIdx, isPart := key.PluginPart(); isPart {
		return r.OpenKindPartExcluding(ctx, viewer, parentKey, partIdx, accept, exclude)
	}
	item, lib, rec, err := r.loadAuthorized(ctx, viewer, key)
	if err != nil {
		if errors.Is(err, core.ErrNotFound) {
			if part, parentItem, _, perr := r.items.GetPartByKey(ctx, key); perr == nil {
				return r.openStoredPartForViewer(ctx, viewer, parentItem.Key, part, accept, exclude)
			}
		}
		return nil, err
	}
	if item.Unavailable != nil {
		return nil, core.ErrNotAvailable
	}
	lv, _, ok := rec.Decl.Level(item.Level)
	if !ok {
		return nil, core.ErrNotFound
	}
	if lv.Playable && item.Playable {
		// Honor the viewer's remembered version choice on Auto open without
		// overwriting the shared default winner in plugin_resolutions.
		if len(exclude) == 0 && viewer != nil && r.resolver != nil {
			if partIdx, single := singlePartIndex(item); single {
				title := r.projectedTitle(ctx, item, rec, lib)
				_, hasTitle := r.resolver.ViewerChoiceFor(viewer.ID, item.Key)
				hasShow := false
				if !hasTitle && title.Type == core.TypeEpisode && title.ShowKey.Valid() {
					_, hasShow = r.resolver.ViewerChoiceFor(viewer.ID, title.ShowKey)
				}
				if hasTitle || hasShow {
					refused := r.refused.get(refusedKey(item.Ref, partIdx), r.refusedNow())
					var result kindResolveResult
					var cerr error
					if len(refused) > 0 {
						result, cerr = r.resolveSourcesFlight(withHostRefused(ctx, refused), rec, lib, item, partIdx, "", accept, refused)
					} else {
						result, cerr = r.resolveCandidates(ctx, rec, lib, item, partIdx, accept)
					}
					if len(refused) > 0 || cerr != nil || result.pendingFallback != nil {
						ctx = context.WithValue(ctx, kindOpenResultKey{flightKeyForItem(item.Ref, partIdx)}, kindOpenOutcome{result: result, err: cerr, exclude: refused})
					}
					if cerr == nil && len(result.sources) > 0 {
						sources := result.sources
						nowUnix := r.now().Unix()
						live := make([]core.PlayableSource, 0, len(sources))
						rels := make([]core.Release, 0, len(sources))
						for _, src := range sources {
							if r.stereoKindSource(rec.PluginID, src, item.Title) || sourceExcluded(src, item.Title, refused) || (src.ExpiresAt > 0 && nowUnix >= src.ExpiresAt) {
								continue
							}
							live = append(live, src)
							rels = append(rels, playableSourceRelease(src, item.Title))
						}
						if idx, _ := r.resolver.MatchViewerChoice(viewer.ID, title, rels); idx >= 0 {
							if media, oerr := r.openSingleSource(ctx, rec, lib, item, partIdx, live[idx], false, nil, sources); oerr == nil {
								return media, nil
							}
						}
					}
				}
			}
		}
		return r.openPlayableItemMediaExcluding(ctx, rec, lib, item, accept, exclude)
	}

	synID := "kind:" + key.String()
	if slices.Contains(exclude, synID) {
		return nil, core.ErrNotAvailable
	}
	leaves, err := r.collectPlayableLeaves(ctx, rec, item)
	if err != nil {
		return nil, err
	}
	if len(leaves) == 0 {
		return nil, core.ErrNotAvailable
	}
	seqLeaves := make([]kindstream.Leaf, len(leaves))
	var totalDur time.Duration
	for i, leaf := range leaves {
		leafItem := leaf
		totalDur += extractItemDuration(leafItem, rec.Decl)
		leafSize, leafMIME, lerr := r.resolveLeafSizeAndMIME(ctx, rec, lib, leafItem, accept)
		if lerr != nil {
			return nil, lerr
		}
		seqLeaves[i] = kindstream.Leaf{
			Name: leafItem.Title,
			MIME: leafMIME,
			Size: leafSize,
			Open: func(lctx context.Context) (kindstream.ByteSource, error) {
				bs, _, _, oerr := r.openPlayableItemByteSourceExcluding(lctx, rec, lib, leafItem, accept, exclude)
				return bs, oerr
			},
		}
	}
	seq := kindstream.NewSequence(seqLeaves)
	return &frontend.KindMedia{
		ReaderAt: seq,
		Closer:   seq,
		Size:     seq.Size(),
		MIME:     seq.MIME(),
		Duration: totalDur,
		Name:     item.Title,
		Release: core.Release{
			ID:       synID,
			Name:     item.Title,
			Protocol: core.ProtocolHTTP,
			Size:     seq.Size(),
		},
	}, nil
}

// OpenKindPart implements frontend.KindPartStreams (#576). It opens one zero-based
// part of a multi-part plugin kind item, passing KindResolveRequest.PartIndex
// to the plugin's /resolve route.
func (r *KindResolver) OpenKindPart(ctx context.Context, viewer *core.Viewer, key core.RatingKey, partIndex int, accept []string) (*frontend.KindMedia, error) {
	return r.OpenKindPartExcluding(ctx, viewer, key, partIndex, accept, nil)
}

// OpenKindPartExcluding opens one zero-based part of a multi-part plugin kind
// item while skipping candidate release IDs listed in exclude.
func (r *KindResolver) OpenKindPartExcluding(ctx context.Context, viewer *core.Viewer, key core.RatingKey, partIndex int, accept, exclude []string) (*frontend.KindMedia, error) {
	ctx = withKindTraceViewer(ctx, viewer)
	ctx = releasehealth.WithPlayback(ctx)
	if r.waitsPreparing(ctx) {
		return r.waitPreparing(ctx, func(ctx context.Context) (*frontend.KindMedia, error) {
			return r.OpenKindPartExcluding(ctx, viewer, key, partIndex, accept, exclude)
		})
	}
	if r == nil || r.items == nil || r.libs == nil || !key.IsPluginKey() || partIndex < 0 {
		return nil, core.ErrNotFound
	}
	if core.IndexerPurpose(ctx) == core.IndexerPurposeOther {
		ctx = core.WithIndexerPurpose(ctx, core.IndexerPurposePlayback)
	}
	if parentKey, _, isPart := key.PluginPart(); isPart {
		key = parentKey
	}
	item, lib, rec, err := r.loadAuthorized(ctx, viewer, key)
	if err != nil {
		return nil, err
	}
	if item.Unavailable != nil {
		return nil, core.ErrNotAvailable
	}
	lv, _, ok := rec.Decl.Level(item.Level)
	if !ok {
		return nil, core.ErrNotFound
	}
	if lv.Playable && item.Playable {
		parts := r.itemParts(ctx, item)
		if len(parts) == 0 || partIndex >= len(parts) {
			return nil, core.ErrNotFound
		}
		if partIndex < len(parts) && parts[partIndex].FileIndex != nil {
			if media, ok, ferr := r.tryOpenPartFromParentRelease(ctx, rec, lib, item, partIndex, parts[partIndex], accept, exclude); ok {
				return media, ferr
			}
		}
		idx := partIndex
		bs, winning, err := r.openItemByteSourceExcluding(ctx, rec, lib, item, &idx, accept, exclude)
		if err != nil {
			return nil, err
		}
		var dur time.Duration
		if partIndex < len(parts) {
			bs = withPartDefaults(bs, parts[partIndex], item.Title)
			if parts[partIndex].DurationSec > 0 {
				dur = time.Duration(parts[partIndex].DurationSec * float64(time.Second))
			}
		}
		if dur == 0 && len(parts) <= 1 {
			dur = extractItemDuration(item, rec.Decl)
		}
		rel := r.kindDiagnosticRelease(ctx, winning, firstNonEmpty(bs.Name(), item.Title))
		if rel.Size <= 0 {
			rel.Size = bs.Size()
		}
		if rel.Name == "" {
			rel.Name = firstNonEmpty(bs.Name(), item.Title)
		}
		return &frontend.KindMedia{
			ReaderAt:    bs,
			Closer:      bs,
			Size:        bs.Size(),
			MIME:        bs.MIME(),
			Duration:    dur,
			Name:        bs.Name(),
			Release:     rel,
			MediaSource: unwrapKindMediaSource(bs),
		}, nil
	}

	leaves, err := r.collectPlayableLeaves(ctx, rec, item)
	if err != nil {
		return nil, err
	}
	if partIndex >= len(leaves) {
		return nil, core.ErrNotFound
	}
	return r.openPlayableItemMediaExcluding(ctx, rec, lib, leaves[partIndex], accept, exclude)
}

func (r *KindResolver) itemParts(ctx context.Context, item core.KindItem) []core.KindItemPart {
	if r != nil && r.items != nil && item.Ref != "" {
		if stored, err := r.items.ListParts(ctx, item.Ref); err == nil && len(stored) > 0 {
			out := make([]core.KindItemPart, len(stored))
			for i, sp := range stored {
				out[i] = sp.KindItemPart()
			}
			return out
		}
	}
	return core.ExtractKindItemPartsFromItem(item)
}

func (r *KindResolver) openStoredPartForViewer(ctx context.Context, viewer *core.Viewer, parentKey core.RatingKey, part pluginitems.StoredPart, accept, exclude []string) (*frontend.KindMedia, error) {
	parentItem, lib, rec, err := r.loadAuthorized(ctx, viewer, parentKey)
	if err != nil {
		return nil, err
	}
	if parentItem.Unavailable != nil {
		return nil, core.ErrNotAvailable
	}
	kp := part.KindItemPart()
	if kp.FileIndex != nil {
		if media, ok, ferr := r.tryOpenPartFromParentRelease(ctx, rec, lib, parentItem, part.PartIndex, kp, accept, exclude); ok {
			return media, ferr
		}
	}
	return r.OpenKindPartExcluding(ctx, viewer, parentKey, part.PartIndex, accept, exclude)
}

func (r *KindResolver) cachedPartParentSource(ctx context.Context, parent core.KindItem) (*core.PlayableSource, bool) {
	nowUnix := r.now().Unix()
	var baseSrc *core.PlayableSource
	var vaultedOnly bool
	if cached, ok, expired, err := r.items.GetPartResolutionForOpen(ctx, parent.Ref, nil); err == nil && ok {
		if !expired && strings.EqualFold(strings.TrimSpace(cached.Pattern), kindstream.PatternRelease) && cached.Release != nil && (cached.ExpiresAt == 0 || nowUnix < cached.ExpiresAt) {
			baseSrc = &cached
		} else if expired && r.canReuseVaultedSource(cached) {
			baseSrc, vaultedOnly = &cached, true
		}
	}
	if baseSrc == nil {
		if cands, ok := r.cachedCandidates(resolveFlightKey{ref: parent.Ref, part: -1}); ok {
			for _, cand := range cands {
				if strings.EqualFold(strings.TrimSpace(cand.Pattern), kindstream.PatternRelease) && cand.Release != nil && (cand.ExpiresAt == 0 || nowUnix < cand.ExpiresAt) {
					cp := cand
					baseSrc = &cp
					break
				}
			}
		}
	}
	return baseSrc, vaultedOnly
}

func (r *KindResolver) tryOpenPartFromParentRelease(ctx context.Context, rec pluginitems.KindRecord, lib core.Library, parent core.KindItem, partIndex int, part core.KindItemPart, accept, exclude []string) (*frontend.KindMedia, bool, error) {
	if part.FileIndex == nil || *part.FileIndex < 0 {
		return nil, false, nil
	}
	baseSrc, vaultedOnly := r.cachedPartParentSource(ctx, parent)
	if baseSrc == nil {
		return nil, false, nil
	}
	relHint := *baseSrc.Release
	fi := *part.FileIndex
	relHint.FileIndex = &fi
	relHint.File = ""
	if relHint.Candidate != nil {
		cc := *relHint.Candidate
		cc.FileIndex = &fi
		relHint.Candidate = &cc
	}
	partSrc := *baseSrc
	partSrc.Release = &relHint
	if part.MIME != "" {
		partSrc.MIME = part.MIME
	}
	if part.Size > 0 {
		partSrc.Size = part.Size
	}
	if part.DurationSec > 0 {
		partSrc.DurationSec = part.DurationSec
	}
	if part.Name != "" {
		partSrc.Label = part.Name
	}
	rel := r.kindDiagnosticRelease(ctx, partSrc, firstNonEmpty(part.Name, parent.Title))
	if slices.Contains(exclude, rel.ID) {
		return nil, !vaultedOnly, core.ErrNotAvailable
	}
	idx := partIndex
	if sourceExcluded(partSrc, parent.Title, r.refused.get(refusedKey(parent.Ref, &idx), r.refusedNow())) {
		return nil, false, nil
	}
	openCtx := ctx
	if vaultedOnly {
		openCtx = newznab.WithVaultedPluginNZB(ctx)
	}
	media, err := r.openSingleSource(openCtx, rec, lib, parent, &idx, partSrc, !vaultedOnly, nil, nil)
	if err != nil {
		if ctx.Err() == nil && (errors.Is(err, kindstream.ErrPluginAnswer) || (vaultedOnly && errors.Is(err, core.ErrSourceUnavailable))) {
			return nil, false, nil
		}
		return nil, true, err
	}
	if part.Name != "" {
		media.Name = part.Name
	}
	if media.Duration == 0 && part.DurationSec > 0 {
		media.Duration = time.Duration(part.DurationSec * float64(time.Second))
	}
	return media, true, nil
}

// KindParts implements frontend.KindPartStreams (#576). It returns the declared
// or resolve-time parts of item without opening bytes.
func (r *KindResolver) KindParts(ctx context.Context, viewer *core.Viewer, key core.RatingKey) ([]frontend.KindPart, error) {
	if r == nil || r.items == nil || r.libs == nil || !key.IsPluginKey() {
		return nil, core.ErrNotFound
	}
	item, _, _, err := r.loadAuthorized(ctx, viewer, key)
	if err != nil {
		return nil, err
	}
	if item.Unavailable != nil {
		return nil, core.ErrNotAvailable
	}
	parts := r.itemParts(ctx, item)
	if len(parts) == 0 {
		return nil, nil
	}
	out := make([]frontend.KindPart, len(parts))
	for i, p := range parts {
		idx := i
		size := p.Size
		mime := p.MIME
		if size <= 0 || mime == "" {
			if cachedSrc, ok, cerr := r.items.GetPartResolution(ctx, item.Ref, &idx); cerr == nil && ok {
				if size <= 0 && cachedSrc.Size > 0 {
					size = cachedSrc.Size
				}
				if mime == "" && cachedSrc.MIME != "" {
					mime = cachedSrc.MIME
				}
			}
		}
		out[i] = frontend.KindPart{
			Index:    i,
			Name:     p.Name,
			MIME:     mime,
			Size:     size,
			Duration: time.Duration(p.DurationSec * float64(time.Second)),
		}
	}
	return out, nil
}

func (r *KindResolver) openPlayableItemMediaExcluding(ctx context.Context, rec pluginitems.KindRecord, lib core.Library, item core.KindItem, accept, exclude []string) (*frontend.KindMedia, error) {
	bs, dur, rel, err := r.openPlayableItemByteSourceExcluding(ctx, rec, lib, item, accept, exclude)
	if err != nil {
		return nil, err
	}
	if rel.Size <= 0 {
		rel.Size = bs.Size()
	}
	if rel.Name == "" {
		rel.Name = firstNonEmpty(bs.Name(), item.Title)
	}
	return &frontend.KindMedia{
		ReaderAt:    bs,
		Closer:      bs,
		Size:        bs.Size(),
		MIME:        bs.MIME(),
		Duration:    dur,
		Name:        bs.Name(),
		Release:     rel,
		MediaSource: unwrapKindMediaSource(bs),
	}, nil
}

func (r *KindResolver) openPlayableItemByteSource(ctx context.Context, rec pluginitems.KindRecord, lib core.Library, item core.KindItem, accept []string) (kindstream.ByteSource, time.Duration, error) {
	bs, dur, _, err := r.openPlayableItemByteSourceExcluding(ctx, rec, lib, item, accept, nil)
	return bs, dur, err
}

func (r *KindResolver) openPlayableItemByteSourceExcluding(ctx context.Context, rec pluginitems.KindRecord, lib core.Library, item core.KindItem, accept, exclude []string) (kindstream.ByteSource, time.Duration, core.Release, error) {
	parts := core.ExtractKindItemPartsFromItem(item)
	if len(parts) == 0 {
		bs, winning, err := r.openItemByteSourceExcluding(ctx, rec, lib, item, nil, accept, exclude)
		if err != nil {
			return nil, 0, core.Release{}, err
		}
		return bs, extractItemDuration(item, rec.Decl), r.kindDiagnosticRelease(ctx, winning, item.Title), nil
	}
	if len(parts) == 1 {
		idx := 0
		bs, winning, err := r.openItemByteSourceExcluding(ctx, rec, lib, item, &idx, accept, exclude)
		if err != nil {
			return nil, 0, core.Release{}, err
		}
		bs = withPartDefaults(bs, parts[0], item.Title)
		dur := extractItemDuration(item, rec.Decl)
		if dur == 0 && parts[0].DurationSec > 0 {
			dur = time.Duration(parts[0].DurationSec * float64(time.Second))
		}
		return bs, dur, r.kindDiagnosticRelease(ctx, winning, item.Title), nil
	}

	// Multi-part item (#576): open part 0 up front so any pending/unavailable
	// status surfaces before HTTP headers are written, and assemble a Sequence
	// over all parts so whole-item readers stream every file in order.
	zero := 0
	firstRaw, winning0, err := r.openItemByteSourceExcluding(ctx, rec, lib, item, &zero, accept, exclude)
	if err != nil {
		return nil, 0, core.Release{}, err
	}
	firstBS := withPartDefaults(firstRaw, parts[0], item.Title)

	var firstMu sync.Mutex
	preopened := firstBS
	releasePreopened := func() error {
		firstMu.Lock()
		bs := preopened
		preopened = nil
		firstMu.Unlock()
		if bs != nil {
			return bs.Close()
		}
		return nil
	}

	seqLeaves := make([]kindstream.Leaf, len(parts))
	part0Copy := parts[0]
	seqLeaves[0] = kindstream.Leaf{
		Name: firstNonEmpty(part0Copy.Name, firstBS.Name(), fmt.Sprintf("%s (part 1)", item.Title)),
		MIME: firstNonEmpty(firstBS.MIME(), part0Copy.MIME),
		Size: firstBS.Size(),
		Open: func(lctx context.Context) (kindstream.ByteSource, error) {
			firstMu.Lock()
			bs := preopened
			preopened = nil
			firstMu.Unlock()
			if bs != nil {
				return bs, nil
			}
			idx := 0
			reopened, _, oerr := r.openItemByteSourceExcluding(lctx, rec, lib, item, &idx, accept, exclude)
			if oerr != nil {
				return nil, oerr
			}
			return withPartDefaults(reopened, part0Copy, item.Title), nil
		},
	}

	var sumPartDur time.Duration
	if parts[0].DurationSec > 0 {
		sumPartDur += time.Duration(parts[0].DurationSec * float64(time.Second))
	}

	for i := 1; i < len(parts); i++ {
		partCopy := parts[i]
		partIdx := i
		if partCopy.DurationSec > 0 {
			sumPartDur += time.Duration(partCopy.DurationSec * float64(time.Second))
		}
		partSize, partMIME, perr := r.resolvePartSizeAndMIME(ctx, rec, lib, item, partCopy, accept)
		if perr != nil {
			_ = releasePreopened()
			return nil, 0, core.Release{}, perr
		}
		seqLeaves[i] = kindstream.Leaf{
			Name: firstNonEmpty(partCopy.Name, fmt.Sprintf("%s (part %d)", item.Title, partIdx+1)),
			MIME: partMIME,
			Size: partSize,
			Open: func(lctx context.Context) (kindstream.ByteSource, error) {
				bs, _, oerr := r.openItemByteSourceExcluding(lctx, rec, lib, item, &partIdx, accept, exclude)
				if oerr != nil {
					return nil, oerr
				}
				return withPartDefaults(bs, partCopy, item.Title), nil
			},
		}
	}

	dur := extractItemDuration(item, rec.Decl)
	if dur == 0 {
		dur = sumPartDur
	}
	seq := kindstream.NewSequence(seqLeaves)
	rel := r.kindDiagnosticRelease(ctx, winning0, item.Title)
	rel.Size = seq.Size()
	return &preopenedSequence{
		ByteSource: seq,
		name:       firstNonEmpty(item.Title, seq.Name()),
		cleanup:    releasePreopened,
	}, dur, rel, nil
}

func (r *KindResolver) resolvePartSizeAndMIME(ctx context.Context, rec pluginitems.KindRecord, lib core.Library, item core.KindItem, part core.KindItemPart, accept []string) (int64, string, error) {
	idx := part.Index
	size := part.Size
	mime := part.MIME
	cachedSrc, ok, cerr := r.items.GetPartResolution(ctx, item.Ref, &idx)
	if cerr != nil {
		return 0, "", cerr
	}
	if ok {
		if size <= 0 && cachedSrc.Size > 0 {
			size = cachedSrc.Size
		}
		if mime == "" && cachedSrc.MIME != "" {
			mime = cachedSrc.MIME
		}
	}
	if size > 0 {
		return size, mime, nil
	}
	bs, err := r.openItemByteSource(ctx, rec, lib, item, &idx, accept)
	if err != nil {
		return 0, "", err
	}
	size = bs.Size()
	if mime == "" && bs.MIME() != "" {
		mime = bs.MIME()
	}
	_ = bs.Close()
	return size, mime, nil
}

func (r *KindResolver) resolveLeafSizeAndMIME(ctx context.Context, rec pluginitems.KindRecord, lib core.Library, leaf core.KindItem, accept []string) (int64, string, error) {
	if parts := core.ExtractKindItemPartsFromItem(leaf); len(parts) > 0 {
		bs, _, err := r.openPlayableItemByteSource(ctx, rec, lib, leaf, accept)
		if err != nil {
			return 0, "", err
		}
		size := bs.Size()
		mime := bs.MIME()
		_ = bs.Close()
		return size, mime, nil
	}
	size, mime := extractItemSizeAndMIME(leaf, rec.Decl)
	if size > 0 {
		return size, mime, nil
	}
	cachedSrc, ok, cerr := r.items.GetResolution(ctx, leaf.Ref)
	if cerr != nil {
		return 0, "", cerr
	}
	if ok && cachedSrc.Size > 0 {
		if cachedSrc.MIME != "" {
			mime = cachedSrc.MIME
		}
		return cachedSrc.Size, mime, nil
	}
	bs, err := r.openItemByteSource(ctx, rec, lib, leaf, nil, accept)
	if err != nil {
		return 0, "", err
	}
	size = bs.Size()
	if bs.MIME() != "" {
		mime = bs.MIME()
	}
	_ = bs.Close()
	return size, mime, nil
}

// KindLeaves implements frontend.KindStreams.
func (r *KindResolver) KindLeaves(ctx context.Context, viewer *core.Viewer, parent core.RatingKey) ([]frontend.KindLeaf, error) {
	if r == nil || r.items == nil || r.libs == nil || !parent.IsPluginKey() {
		return nil, core.ErrNotFound
	}
	parentItem, _, rec, err := r.loadAuthorized(ctx, viewer, parent)
	if err != nil {
		return nil, err
	}
	leaves, err := r.collectPlayableLeaves(ctx, rec, parentItem)
	if err != nil {
		return nil, err
	}
	out := make([]frontend.KindLeaf, len(leaves))
	for i, leaf := range leaves {
		out[i] = frontend.KindLeaf{
			Key:      leaf.Key,
			Index:    leaf.Index,
			Title:    leaf.Title,
			Duration: extractItemDuration(leaf, rec.Decl),
		}
	}
	return out, nil
}

// KeyForRef implements frontend.KindRefKeys. It maps a plugin ItemRef to the
// stored item's RatingKey, refusing hidden libraries and viewers who cannot
// open them.
func (r *KindResolver) KeyForRef(ctx context.Context, viewer *core.Viewer, ref core.ItemRef) (core.RatingKey, error) {
	if r == nil || r.items == nil || r.libs == nil || !ref.Valid() {
		return 0, core.ErrNotFound
	}
	item, libID, err := r.items.GetByRef(ctx, ref)
	if err != nil {
		return 0, core.ErrNotFound
	}
	lib, err := r.libs.Get(ctx, libID)
	if err != nil || lib.Hidden || viewer == nil || viewer.ID <= 0 || !viewer.AllowsLibrary(lib.ID) {
		return 0, core.ErrNotFound
	}
	if r.authorize != nil {
		if err := r.authorize(ctx, viewer, item.Key); err != nil {
			return 0, err
		}
	}
	return item.Key, nil
}

// RefsForKeys implements frontend.KindRefKeys. It returns the ItemRef of each
// key the viewer may see; unknown or unauthorized keys are omitted. The page
// is caller-bounded, so this is a handful of indexed reads, never a walk.
func (r *KindResolver) RefsForKeys(ctx context.Context, viewer *core.Viewer, keys []core.RatingKey) (map[core.RatingKey]core.ItemRef, error) {
	out := make(map[core.RatingKey]core.ItemRef, len(keys))
	if r == nil || r.items == nil || r.libs == nil || viewer == nil || viewer.ID <= 0 {
		return out, nil
	}
	for _, key := range keys {
		if !key.IsPluginKey() {
			continue
		}
		item, libID, err := r.items.GetByKey(ctx, key)
		if err != nil {
			continue
		}
		lib, err := r.libs.Get(ctx, libID)
		if err != nil || lib.Hidden || !viewer.AllowsLibrary(lib.ID) {
			continue
		}
		if r.authorize != nil {
			if err := r.authorize(ctx, viewer, item.Key); err != nil {
				continue
			}
		}
		out[key] = item.Ref
	}
	return out, nil
}

const (
	sourceIndexerSearchTimeout = 30 * time.Second
	sourceReleaseFilesTimeout  = 30 * time.Second
	sourceDebridCheckTimeout   = 15 * time.Second
	sourceDebridAcquireTimeout = 30 * time.Second

	// Viewer / deadline-bounded indexer_search leaves at least
	// max(1.5 s, 35% of remaining time) so the calling plugin can still rank
	// candidates, run a debrid check, and return before its route deadline.
	indexerSearchReserveFloor = 1500 * time.Millisecond
	indexerSearchReservePct   = 35
)

// defaultIndexerWaitBudget computes the default deadline-aware wait budget for
// an indexer_search call under ctx. It returns 0 when ctx has no deadline or
// when a background/granted-limits call still has more remaining time than
// ceiling (so background jobs keep waiting up to the full ceiling unchanged).
func defaultIndexerWaitBudget(ctx context.Context, now time.Time, ceiling time.Duration) time.Duration {
	dl, ok := ctx.Deadline()
	if !ok {
		return 0
	}
	remaining := dl.Sub(now)
	if remaining <= 0 {
		return 0
	}
	callPath := wasm.CallPath(ctx)
	if (wasm.IsBackgroundCall(ctx) || (callPath != "" && wasm.GrantedLimitsPath(callPath))) && remaining > ceiling {
		return 0
	}
	reserve := max(indexerSearchReserveFloor, remaining*indexerSearchReservePct/100)
	wait := remaining - reserve
	// Join smoothly at remaining == 2 s (where remaining - 1.5 s == remaining/4 == 0.5 s)
	// so tight callers still get a bounded wait rather than falling back to 0 (unbounded).
	if floor := remaining / 4; wait < floor {
		wait = floor
	}
	wait = max(time.Millisecond, wait)
	if ceiling > 0 && wait >= ceiling {
		return 0
	}
	return wait
}

func withHardTimeout(ctx context.Context, limit time.Duration) (context.Context, context.CancelFunc) {
	if limit <= 0 {
		return ctx, func() {}
	}
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= limit {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, limit)
}

func singleIndexerSkipped(name string, skip, only []string) bool {
	target := strings.ToLower(strings.TrimSpace(name))
	for _, s := range skip {
		if k := strings.ToLower(strings.TrimSpace(s)); k != "" && k == target {
			return true
		}
	}
	hasOnly := false
	matchedOnly := false
	for _, s := range only {
		if k := strings.ToLower(strings.TrimSpace(s)); k != "" {
			hasOnly = true
			if k == target {
				matchedOnly = true
			}
		}
	}
	return hasOnly && !matchedOnly
}

type resolveSearchStateKey struct{}

type resolveSearchState struct {
	mu               sync.Mutex
	searches         map[string]kindSearchOutcome
	budgetSkipped    bool
	candidatesFound  bool
	indexerAnswered  bool
	pausedIndexers   map[string]string
	inFlight         int
	sliceSourceCalls int
	sliceWorkKeys    map[string]struct{}
	playbackCtx      context.Context
	indexerSearches  map[string]*resolveIndexerLookup
	lookupLimitHit   bool
}

func withResolveSearchState(ctx context.Context) (context.Context, *resolveSearchState) {
	st := &resolveSearchState{}
	return context.WithValue(ctx, resolveSearchStateKey{}, st), st
}

func resolveSearchStateFrom(ctx context.Context) *resolveSearchState {
	if ctx == nil {
		return nil
	}
	st, _ := ctx.Value(resolveSearchStateKey{}).(*resolveSearchState)
	return st
}

func (s *resolveSearchState) beginSlice() {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.sliceSourceCalls = 0
	s.sliceWorkKeys = nil
	s.mu.Unlock()
}

func beginResolveSourceWork(ctx context.Context, workKey string) func() {
	st := resolveSearchStateFrom(ctx)
	if st == nil {
		return func() {}
	}
	st.mu.Lock()
	st.inFlight++
	st.sliceSourceCalls++
	if workKey != "" {
		if st.sliceWorkKeys == nil {
			st.sliceWorkKeys = make(map[string]struct{})
		}
		st.sliceWorkKeys[workKey] = struct{}{}
	}
	st.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			st.mu.Lock()
			if st.inFlight > 0 {
				st.inFlight--
			}
			st.mu.Unlock()
		})
	}
}

func noteResolveSourceWork(ctx context.Context, workKey string, cached bool) {
	st := resolveSearchStateFrom(ctx)
	if st == nil {
		return
	}
	st.mu.Lock()
	st.sliceSourceCalls++
	if !cached && workKey != "" {
		if st.sliceWorkKeys == nil {
			st.sliceWorkKeys = make(map[string]struct{})
		}
		st.sliceWorkKeys[workKey] = struct{}{}
	}
	st.mu.Unlock()
}

func (s *resolveSearchState) timeoutProgressSnapshot() (hasPending, hasActivity bool, workKeys []string) {
	if s == nil {
		return false, false, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	hasPending = s.hasPendingLocked()
	hasActivity = s.inFlight > 0 || s.sliceSourceCalls > 0
	if len(s.sliceWorkKeys) > 0 {
		workKeys = make([]string, 0, len(s.sliceWorkKeys))
		for wk := range s.sliceWorkKeys {
			workKeys = append(workKeys, wk)
		}
	}
	return hasPending, hasActivity, workKeys
}

type kindSearchOutcome struct {
	pending    bool
	timedOut   bool
	unanswered []string
	hostBusy   bool
}

func noteResolveSearchResult(ctx context.Context, key string, res core.SourceResolveResult, err error) {
	st := resolveSearchStateFrom(ctx)
	if st == nil {
		return
	}
	if res.SearchID != "" {
		key = res.SearchID
	}
	outcome := kindSearchOutcome{
		pending:  len(res.Pending) > 0 || (res.Done != nil && !*res.Done),
		timedOut: errors.Is(err, context.DeadlineExceeded),
		hostBusy: errors.Is(err, core.ErrIndexerHostBusy),
	}
	incomplete := err != nil
	st.mu.Lock()
	defer st.mu.Unlock()
	st.candidatesFound = st.candidatesFound || len(res.Candidates) > 0
	for _, status := range res.Indexers {
		switch {
		case status.Status == core.IndexerStatusAnswered:
			st.indexerAnswered = true
			continue
		case status.Error == "host_busy":
			outcome.hostBusy = true
		case status.Error == "budget_exhausted":
			st.budgetSkipped = true
		case status.Status == core.IndexerStatusSkipped && status.Reason == core.IndexerSkipReasonPaused:
			if st.pausedIndexers == nil {
				st.pausedIndexers = make(map[string]string)
			}
			st.pausedIndexers[status.IndexerID] = status.ConfiguredName
		case status.Status == core.IndexerStatusSkipped || status.Error == "category_unsupported":
			// The plugin or caller explicitly excluded this indexer.
			continue
		}
		outcome.pending = outcome.pending || status.Status == core.IndexerStatusPending
		outcome.timedOut = outcome.timedOut || status.Status == core.IndexerStatusTimedOut || status.Error == "timeout"
		incomplete = true
		if status.ConfiguredName != "" {
			outcome.unanswered = append(outcome.unanswered, logredact.Source(status.ConfiguredName))
		}
	}
	if outcome.pending || incomplete {
		if st.searches == nil {
			st.searches = make(map[string]kindSearchOutcome)
		}
		if previous := st.searches[key]; err != nil && len(res.Indexers) == 0 {
			// A cancelled poll or failed scoring cannot erase the
			// outstanding indexers from the previous snapshot.
			outcome.unanswered = previous.unanswered
			outcome.timedOut = outcome.timedOut || previous.timedOut
			outcome.hostBusy = outcome.hostBusy || previous.hostBusy
		}
		st.searches[key] = outcome
	} else {
		delete(st.searches, key)
	}
}

func (s *resolveSearchState) indexerPause() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.indexerAnswered || len(s.pausedIndexers) == 0 {
		return nil
	}
	names := slices.Collect(maps.Values(s.pausedIndexers))
	slices.Sort(names)
	return &core.IndexersPausedError{Names: slices.Compact(names)}
}

func noteResolveBudgetSkip(ctx context.Context) {
	st := resolveSearchStateFrom(ctx)
	if st == nil {
		return
	}
	st.mu.Lock()
	st.budgetSkipped = true
	st.mu.Unlock()
}

func (s *resolveSearchState) hasPending() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hasPendingLocked()
}

func (s *resolveSearchState) hasPendingLocked() bool {
	for _, outcome := range s.searches {
		if outcome.pending {
			return true
		}
	}
	return false
}

func (s *resolveSearchState) shouldReportBudgetSkip() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.budgetSkipped {
		return false
	}
	for _, outcome := range s.searches {
		if outcome.hostBusy {
			return false
		}
	}
	return true
}

func (r *KindResolver) resolveIndexerSearch(ctx context.Context, pluginID string, q core.SourceQuery) (res core.SourceResolveResult, err error) {
	if q.Stream {
		res, err := r.startStreamingIndexerSearch(ctx, pluginID, q)
		noteResolveSearchResult(ctx, "stream-start", res, err)
		return res, err
	}
	key := indexerLookupKey(q)
	defer func() { noteResolveSearchResult(ctx, key, res, err) }()
	query, category, err := r.validateIndexerSearchQuery(ctx, q)
	if err != nil {
		return core.SourceResolveResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return core.SourceResolveResult{}, err
	}
	if r.indexer == nil {
		return core.SourceResolveResult{Candidates: []core.SourceCandidate{}}, nil
	}
	if r.speculativeSourceBudgetPaused(ctx) {
		noteResolveBudgetSkip(ctx)
		var statuses []core.IndexerSearchStatus
		if dir, ok := r.indexer.(core.IndexerDirectory); ok {
			statuses = dir.EnabledIndexerStatuses(core.IndexerStatusSkipped)
		}
		return core.SourceResolveResult{Candidates: []core.SourceCandidate{}, Indexers: statuses}, nil
	}

	ceiling := r.streamCeilingDuration()
	searchReq := core.SearchRequest{
		Title:       query,
		Category:    category,
		CategoryKey: q.CategoryKey,
		Lookup:      q.Lookup,
	}
	opts := core.IndexerSearchOptions{
		FirstResults:      q.FirstResults,
		MinResults:        q.MinResults,
		SkipIndexers:      q.SkipIndexers,
		OnlyIndexers:      q.OnlyIndexers,
		BackgroundTimeout: ceiling,
	}
	if q.SettleMS != nil {
		opts.Settle = min(time.Duration(*q.SettleMS)*time.Millisecond, ceiling)
		opts.SettleSet = true
	}
	if q.TimeoutMS > 0 {
		opts.WaitTimeout = min(time.Duration(q.TimeoutMS)*time.Millisecond, ceiling)
	}
	if waitBudget := defaultIndexerWaitBudget(ctx, r.now(), ceiling); waitBudget > 0 {
		if opts.WaitTimeout == 0 || opts.WaitTimeout > waitBudget {
			opts.WaitTimeout = waitBudget
		}
	}

	var (
		rels     []core.Release
		statuses []core.IndexerSearchStatus
		pending  []core.IndexerRef
	)
	if csi, ok := r.indexer.(core.ControlledSearchIndexer); ok {
		searchCtx := ctx
		if opts.WaitTimeout == 0 {
			var cancel context.CancelFunc
			searchCtx, cancel = withHardTimeout(ctx, ceiling)
			defer cancel()
		}
		var sr core.IndexerSearchResult
		if st := resolveSearchStateFrom(ctx); st != nil && st.playbackCtx != nil {
			return r.continueIndexerSearch(searchCtx, st, key, csi, q, searchReq, opts)
		}
		r.noteIndexerSearchStarted(ctx, key, opts)
		sr, err = csi.SearchWithOptions(searchCtx, searchReq, opts)
		rels = sr.Releases
		statuses = sr.Indexers
		if len(sr.Pending) > 0 {
			pending = sr.Pending
		}
		if err != nil {
			if searchCtx.Err() != nil {
				return core.SourceResolveResult{Indexers: statuses, Pending: pending}, searchCtx.Err()
			}
			if errors.Is(err, core.ErrBudgetExhausted) {
				noteResolveBudgetSkip(ctx)
				r.noteSpeculativeSourceBudgetExhausted(ctx)
			}
			// One broken indexer (a missing site definition, an outage)
			// fails the whole fan-out when nobody else had a match. For a
			// plugin that is simply "no releases": its search must not
			// throw because of an indexer it never chose.
			r.log.Debug("plugin indexer search found nothing; some indexers failed")
			if len(statuses) == 0 && len(pending) == 0 {
				return core.SourceResolveResult{}, err
			}
			return core.SourceResolveResult{Candidates: []core.SourceCandidate{}, Indexers: statuses, Pending: pending}, nil
		}
	} else {
		name := r.indexer.Name()
		if singleIndexerSkipped(name, opts.SkipIndexers, opts.OnlyIndexers) {
			return core.SourceResolveResult{
				Candidates: []core.SourceCandidate{},
				Indexers: []core.IndexerSearchStatus{{
					IndexerID: name,
					Indexer:   name,
					Status:    core.IndexerStatusSkipped,
					MS:        0,
				}},
			}, nil
		}
		limit := ceiling
		if opts.WaitTimeout > 0 {
			limit = opts.WaitTimeout
		}
		searchCtx, cancel := withHardTimeout(ctx, limit)
		defer cancel()
		started := time.Now()
		rels, err = r.indexer.Search(searchCtx, searchReq)
		ms := max(int64(0), time.Since(started).Milliseconds())
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(searchCtx.Err(), context.DeadlineExceeded) {
				return core.SourceResolveResult{
					Candidates: []core.SourceCandidate{},
					Indexers: []core.IndexerSearchStatus{{
						IndexerID: name,
						Indexer:   name,
						Status:    core.IndexerStatusTimedOut,
						MS:        ms,
					}},
				}, nil
			}
			if errors.Is(err, core.ErrBudgetExhausted) {
				noteResolveBudgetSkip(ctx)
				r.noteSpeculativeSourceBudgetExhausted(ctx)
			}
			r.log.Debug("plugin indexer search found nothing; some indexers failed")
			return core.SourceResolveResult{
				Candidates: []core.SourceCandidate{},
				Indexers: []core.IndexerSearchStatus{{
					IndexerID: name,
					Indexer:   name,
					Status:    core.IndexerStatusError,
					MS:        ms,
					Error:     "search_failed",
				}},
			}, nil
		}
		statuses = []core.IndexerSearchStatus{{
			IndexerID: name,
			Indexer:   name,
			Status:    core.IndexerStatusAnswered,
			Results:   len(rels),
			MS:        ms,
		}}
	}

	return r.finishIndexerSearch(ctx, query, q.Profile, rels, statuses, pending)
}

func (r *KindResolver) finishIndexerSearch(ctx context.Context, query, profile string, rels []core.Release, statuses []core.IndexerSearchStatus, pending []core.IndexerRef) (core.SourceResolveResult, error) {
	if query == "" {
		rels = append([]core.Release(nil), rels...)
		sort.SliceStable(rels, func(i, j int) bool {
			pi, pj := rels[i].PubDate, rels[j].PubDate
			if pi.IsZero() != pj.IsZero() {
				return !pi.IsZero()
			}
			return pi.After(pj)
		})
		if len(rels) > maxRecentSourceCandidates {
			rels = rels[:maxRecentSourceCandidates]
		}
	}
	scored, err := r.scoreIndexerReleases(ctx, query, profile, rels)
	if err != nil {
		return core.SourceResolveResult{Indexers: statuses, Pending: pending}, err
	}
	return core.SourceResolveResult{
		Candidates: scored,
		Indexers:   statuses,
		Pending:    pending,
	}, nil
}

// ResolveSourcesWithResult implements plugins.KindBackends.ResolveSourcesResult
// for plugins granted permissions.sources ("search" or "acquire"). For
// indexer_search / streaming / indexers queries it returns the full response
// envelope alongside candidates (#733).
func (r *KindResolver) ResolveSourcesWithResult(ctx context.Context, pluginID string, q core.SourceQuery) (core.SourceResolveResult, error) {
	if r == nil {
		return core.SourceResolveResult{}, core.ErrNotAvailable
	}
	if wasm.IsBackgroundCall(ctx) {
		ctx = core.WithUnattendedSearch(core.WithIndexerPurpose(ctx, core.IndexerPurposeWarmup))
	}
	switch q.Kind {
	case "indexer_search":
		workKey := fmt.Sprintf("indexer_search:%s|%s|%t", strings.TrimSpace(q.Query), strings.TrimSpace(q.Category), q.Stream)
		endWork := beginResolveSourceWork(ctx, workKey)
		defer endWork()
		return r.resolveIndexerSearch(ctx, pluginID, q)
	case "indexer_search_results":
		endWork := beginResolveSourceWork(ctx, "")
		defer endWork()
		res, err := r.pollStreamingIndexerSearch(ctx, pluginID, q)
		noteResolveSearchResult(ctx, strings.TrimSpace(q.SearchID), res, err)
		if len(res.Candidates) > 0 {
			first := res.Candidates[0]
			noteResolveSourceWork(ctx, fmt.Sprintf("indexer_search_results:%s:%s:%s:%s:%d", res.SearchID, first.NZBURL, first.InfoHash, first.Title, len(res.Candidates)), false)
		}
		return res, err
	case "indexer_search_cancel":
		res, err := r.cancelStreamingIndexerSearch(ctx, pluginID, q)
		if err == nil {
			noteResolveSearchResult(ctx, res.SearchID, res, context.Canceled)
		} else {
			noteResolveSearchResult(ctx, strings.TrimSpace(q.SearchID), res, err)
		}
		return res, err
	case "indexers":
		return r.resolveIndexersList(), nil
	case "debrid":
		backend, ok := r.debrid.(interface{ Enabled() bool })
		enabled := ok && backend.Enabled()
		cachedOnly := r.debridCachedOnly()
		return core.SourceResolveResult{Enabled: &enabled, CachedOnly: &cachedOnly}, nil
	}
	ctx, note := withReleaseFilesNote(ctx)
	cands, err := r.resolveSources(ctx, pluginID, q)
	if errors.Is(err, errReleaseFilesStarted) {
		return core.SourceResolveResult{Candidates: []core.SourceCandidate{}, Started: true}, nil
	}
	noteKindSourceFailure(ctx, err)
	if err != nil {
		return core.SourceResolveResult{}, err
	}
	if cands == nil {
		cands = []core.SourceCandidate{}
	}
	result := core.SourceResolveResult{Candidates: cands, ProbeSkipped: note.probeSkipped.Load()}
	if q.Kind == "debrid_check" {
		cachedOnly := r.debridCachedOnly()
		result.CachedOnly = &cachedOnly
	}
	return result, nil
}

// ResolveSources implements plugins.KindBackends.ResolveSources for plugins
// granted permissions.sources ("search" or "acquire"). Capability and
// permission checks are enforced upstream in plugins/host_kinds.go.
func (r *KindResolver) ResolveSources(ctx context.Context, pluginID string, q core.SourceQuery) ([]core.SourceCandidate, error) {
	cands, err := r.resolveSources(ctx, pluginID, q)
	if errors.Is(err, errReleaseFilesStarted) {
		return []core.SourceCandidate{}, nil
	}
	return cands, err
}

func (r *KindResolver) resolveSources(ctx context.Context, pluginID string, q core.SourceQuery) ([]core.SourceCandidate, error) {
	if r == nil {
		return nil, core.ErrNotAvailable
	}
	switch q.Kind {
	case "indexer_search", "indexer_search_results", "indexer_search_cancel", "indexers", "debrid":
		res, err := r.ResolveSourcesWithResult(ctx, pluginID, q)
		if err != nil {
			return nil, err
		}
		return res.Candidates, nil

	case "debrid_check":
		if r.debrid == nil {
			return []core.SourceCandidate{}, nil
		}
		var hashes []string
		seen := make(map[string]bool)
		addHash := func(h string) {
			h = strings.ToLower(strings.TrimSpace(h))
			if h != "" && !seen[h] {
				seen[h] = true
				hashes = append(hashes, h)
			}
		}
		for _, h := range q.InfoHashes {
			addHash(h)
		}
		addHash(q.InfoHash)
		if len(hashes) == 0 {
			return []core.SourceCandidate{}, nil
		}
		sortedHashes := slices.Clone(hashes)
		slices.Sort(sortedHashes)
		workKey := "debrid_check:" + strings.Join(sortedHashes, ",")
		reorder := func(in []core.SourceCandidate) []core.SourceCandidate {
			byHash := make(map[string]core.SourceCandidate, len(in))
			for _, c := range in {
				byHash[c.InfoHash] = c
			}
			out := make([]core.SourceCandidate, len(hashes))
			for i, h := range hashes {
				if c, ok := byHash[h]; ok {
					out[i] = c
				} else {
					out[i] = core.SourceCandidate{InfoHash: h}
				}
			}
			return out
		}
		if handed, ok := r.takeSourceHandoff(workKey); ok {
			noteResolveSourceWork(ctx, workKey, true)
			return reorder(handed), nil
		}
		endWork := beginResolveSourceWork(ctx, workKey)
		defer endWork()
		raw, _, err := r.runDetachedSourceFlight(ctx, workKey, sourceDebridCheckTimeout, func(workCtx context.Context) (any, error) {
			out := make([]core.SourceCandidate, len(sortedHashes))
			if byBackend, ok := r.debrid.(debridCachedByBackend); ok {
				by, _ := byBackend.CheckCachedBy(workCtx, sortedHashes)
				for i, h := range sortedHashes {
					services := by[h]
					out[i] = core.SourceCandidate{
						InfoHash: h,
						Cached:   len(services) > 0,
						CachedBy: services,
					}
				}
				return out, nil
			}
			cached, _ := r.debrid.CheckCached(workCtx, sortedHashes)
			for i, h := range sortedHashes {
				out[i] = core.SourceCandidate{
					InfoHash: h,
					Cached:   cached[h],
				}
			}
			return out, nil
		}, func(res any) {
			if cands, ok := res.([]core.SourceCandidate); ok {
				r.storeSourceHandoff(workKey, cands)
			}
		})
		if err != nil {
			return nil, err
		}
		cands, _ := raw.([]core.SourceCandidate)
		return reorder(cloneSourceCandidates(cands)), nil

	case "nzb_request":
		return r.requestPluginNZB(ctx, q)

	case "release_files":
		if len(q.ArchiveFile) > 1024 {
			return nil, core.ErrSourceUnavailable
		}
		cand := core.SourceCandidate{
			InfoHash:   strings.ToLower(strings.TrimSpace(q.InfoHash)),
			Magnet:     strings.TrimSpace(q.Magnet),
			TorrentURL: strings.TrimSpace(q.TorrentURL),
			TorrentRef: strings.TrimSpace(q.TorrentRef),
			NZBURL:     strings.TrimSpace(q.NZBURL),
			NZBRef:     strings.TrimSpace(q.NZBRef),
		}
		if q.Candidate != nil {
			cand = *q.Candidate
			if q.NZBURL != "" {
				cand.NZBURL = strings.TrimSpace(q.NZBURL)
			}
			if q.NZBRef != "" {
				cand.NZBRef = strings.TrimSpace(q.NZBRef)
			}
			cand.InfoHash = strings.ToLower(strings.TrimSpace(cand.InfoHash))
			cand.Magnet = strings.TrimSpace(cand.Magnet)
			cand.TorrentURL = strings.TrimSpace(cand.TorrentURL)
			cand.NZBURL = strings.TrimSpace(cand.NZBURL)
			if q.InfoHash != "" {
				cand.InfoHash = strings.ToLower(strings.TrimSpace(q.InfoHash))
			}
			if q.Magnet != "" {
				cand.Magnet = strings.TrimSpace(q.Magnet)
			}
			if q.TorrentRef != "" {
				cand.TorrentRef = strings.TrimSpace(q.TorrentRef)
			}
			if q.TorrentURL != "" {
				cand.TorrentURL = strings.TrimSpace(q.TorrentURL)
			}
		}
		if cand.PluginRelease != nil && cand.InfoHash == "" && cand.Magnet == "" && cand.TorrentURL == "" && cand.TorrentRef == "" && cand.NZBURL == "" && cand.NZBRef == "" {
			cand.FileIndex = nil
			cand.Files = nil
			return r.pluginReleaseFiles(ctx, cand)
		}
		// The listing answers for the whole release; any file choice the
		// candidate already carries does not narrow it.
		cand = r.stripCandidateAuth(cand)
		fileCount := max(q.FileCount, cand.FileCount, len(cand.Files))
		listCand := cand
		listCand.FileIndex, listCand.File = nil, ""
		listCand.Files = nil
		rel, err := releaseFromHint(core.ReleaseHint{Candidate: &listCand, FileCount: fileCount}, "")
		if err != nil {
			return nil, err
		}
		if rel.Protocol == core.ProtocolUsenet {
			if r.indexer == nil {
				return []core.SourceCandidate{r.publicLegacyCandidate(ctx, cand)}, nil
			}
			releaseKey := candidateNZBKey(cand)
			workKey := "release_files:" + releaseKey
			if q.SkipProbe {
				// A probe-less listing is its own flight: a full listing must
				// not join it and inherit its approximate sizes.
				workKey = "release_files_skip_probe:" + releaseKey
			}
			if files, skipped, ok := r.lookupUsenetReleaseFiles(releaseKey, q.SkipProbe); ok {
				noteResolveSourceWork(ctx, workKey, true)
				noteReleaseFilesProbeSkipped(ctx, skipped)
				cand.Files = files
				return []core.SourceCandidate{r.publicLegacyCandidate(ctx, cand)}, nil
			}
			list := func(workCtx context.Context) (any, error) {
				// Fetching through the originating indexer is the same call
				// playback makes, so the NZB lands in the vault and playback
				// does not fetch it again.
				start := time.Now()
				data, err := r.fetchPluginNZB(workCtx, rel)
				if err != nil {
					return nil, err
				}
				fetched := time.Now()
				files, stats, err := r.listNZBFiles(workCtx, rel.ID, data, q.SkipProbe)
				if err != nil {
					return nil, err
				}
				listed := time.Now()
				r.log.Debug("release_files listing",
					"release", rel.ID,
					"files", len(files),
					"nzbFetchMs", fetched.Sub(start).Milliseconds(),
					"listMs", listed.Sub(fetched).Milliseconds(),
					"probeMs", stats.ProbeDuration.Milliseconds(),
					"probeSkipped", stats.ProbeSkipped)
				archiveOK := true
				scanStart := time.Now()
				archives, memberCount := 0, 0
				if lister, ok := r.engine.(interface {
					ListArchiveMembers(context.Context, []byte) (map[int][]core.ReleaseMember, error)
				}); ok && lister != nil {
					byVol, lerr := lister.ListArchiveMembers(workCtx, data)
					if lerr != nil {
						archiveOK = false
					} else if len(byVol) > 0 {
						for idx, members := range byVol {
							if idx >= 0 && idx < len(files) {
								files[idx].Members = members
								archives++
								memberCount += len(members)
							}
						}
					}
				}
				scanned := time.Now()
				r.log.Debug("release_files listing done",
					"release", rel.ID,
					"memberScanMs", scanned.Sub(scanStart).Milliseconds(),
					"totalMs", scanned.Sub(start).Milliseconds(),
					"archives", archives,
					"members", memberCount,
					"archiveOK", archiveOK)
				if archiveOK && workCtx.Err() == nil && len(files) > 0 {
					r.storeUsenetReleaseFiles(releaseKey, files, stats.ProbeSkipped)
				}
				return usenetListing{files: files, probeSkipped: stats.ProbeSkipped}, nil
			}
			if q.Detach {
				return nil, r.startDetachedReleaseFiles(ctx, pluginID, workKey, list)
			}
			endWork := beginResolveSourceWork(ctx, workKey)
			defer endWork()
			// With timeoutMs the wait is capped; on expiry the answer is the
			// same as a detached start and the flight keeps running.
			raw, _, err := r.runDetachedSourceFlightWithin(ctx, workKey, sourceReleaseFilesTimeout, list, nil,
				releaseFilesWaitBudget(ctx, time.Now(), q.TimeoutMS))
			if err != nil {
				return nil, err
			}
			listing, _ := raw.(usenetListing)
			noteReleaseFilesProbeSkipped(ctx, listing.probeSkipped)
			cand.Files = cloneReleaseFiles(listing.files)
			return []core.SourceCandidate{r.publicLegacyCandidate(ctx, cand)}, nil
		}
		if rel.Protocol != core.ProtocolTorrent {
			return []core.SourceCandidate{r.publicLegacyCandidate(ctx, cand)}, nil
		}
		workKey := "release_files:torrent:" + rel.ID
		if q.ArchiveFile != "" {
			workKey += ":archive:" + pluginID + ":" + q.ArchiveFile
		}
		if handed, ok := r.takeSourceHandoff(workKey); ok {
			noteResolveSourceWork(ctx, workKey, true)
			return handed, nil
		}
		endWork := beginResolveSourceWork(ctx, workKey)
		defer endWork()
		raw, _, err := r.runDetachedSourceFlight(ctx, workKey, sourceReleaseFilesTimeout, func(workCtx context.Context) (any, error) {
			outCand := cand
			outRel := rel
			if outRel.InfoHash == "" && outRel.MagnetURL == "" && (outRel.NZBURL != "" || outRel.TorrentRef != "") {
				resolved, err := r.resolveTorrent(workCtx, outRel)
				if err != nil {
					return nil, err
				}
				outRel = resolved
				if outRel.InfoHash != "" {
					outCand.InfoHash = outRel.InfoHash
				}
				if outRel.MagnetURL != "" {
					outCand.Magnet = outRel.MagnetURL
				}
			}
			if r.debrid != nil {
				files, err := r.debrid.ListReleaseFiles(workCtx, outRel)
				if err == nil {
					outCand.Cached = true
					if knownLookup, ok := r.debrid.(debridKnownCachedByBackend); ok && outCand.InfoHash != "" {
						outCand.CachedBy = knownLookup.KnownCachedBy(outCand.InfoHash, nil)
					}
					if q.ArchiveFile != "" {
						var listErr error
						files, listErr = r.inspectCachedArchive(workCtx, pluginID, outRel, files, q.ArchiveFile)
						if listErr != nil {
							return nil, listErr
						}
					}
					outCand.Files = files
					outCand.FileCount = len(files)
					return []core.SourceCandidate{r.publicReleaseLinks(outCand)}, nil
				}
				if !errors.Is(err, core.ErrNotCached) && !errors.Is(err, debrid.ErrNoProvider) {
					return nil, err
				}
				outCand.Cached = false
				outCand.CachedBy = nil
			}
			if len(outRel.TorrentFiles) > 0 {
				outCand.Files = slices.Clone(outRel.TorrentFiles)
				outCand.FileCount = len(outCand.Files)
			}
			return []core.SourceCandidate{r.publicReleaseLinks(outCand)}, nil
		}, func(res any) {
			if cands, ok := res.([]core.SourceCandidate); ok {
				r.storeSourceHandoff(workKey, cands)
			}
		})
		if err != nil {
			return nil, err
		}
		cands, _ := raw.([]core.SourceCandidate)
		return cloneSourceCandidates(cands), nil

	case "usenet_check":
		cand := r.stripCandidateAuth(usenetCheckCandidate(q))
		res, err := r.checkUsenetCandidate(ctx, pluginID, cand, q.Probe, q.TimeoutMS)
		if err != nil {
			return nil, err
		}
		cand.UsenetCheck = &res
		return []core.SourceCandidate{r.publicLegacyCandidate(ctx, cand)}, nil

	case "debrid_acquire":
		if r.debrid == nil {
			return nil, core.ErrNotAvailable
		}
		cand := core.SourceCandidate{
			InfoHash:   strings.ToLower(strings.TrimSpace(q.InfoHash)),
			Magnet:     strings.TrimSpace(q.Magnet),
			TorrentURL: strings.TrimSpace(q.TorrentURL),
			TorrentRef: strings.TrimSpace(q.TorrentRef),
		}
		if q.Candidate != nil {
			cand = *q.Candidate
			cand.InfoHash = strings.ToLower(strings.TrimSpace(cand.InfoHash))
			cand.Magnet = strings.TrimSpace(cand.Magnet)
			cand.TorrentURL = strings.TrimSpace(cand.TorrentURL)
			if q.InfoHash != "" {
				cand.InfoHash = strings.ToLower(strings.TrimSpace(q.InfoHash))
			}
			if q.Magnet != "" {
				cand.Magnet = strings.TrimSpace(q.Magnet)
			}
			if q.TorrentRef != "" {
				cand.TorrentRef = strings.TrimSpace(q.TorrentRef)
			}
			if q.TorrentURL != "" {
				cand.TorrentURL = strings.TrimSpace(q.TorrentURL)
			}
		}
		cand = r.stripCandidateAuth(cand)
		fileCount := max(q.FileCount, cand.FileCount, len(cand.Files))
		rel, err := releaseFromHint(core.ReleaseHint{Candidate: &cand, FileCount: fileCount}, "plugin-kind-acquire")
		if err != nil {
			return nil, err
		}
		rel.Protocol = core.ProtocolTorrent
		workKey := "debrid_acquire:" + rel.ID
		if handed, ok := r.takeSourceHandoff(workKey); ok {
			noteResolveSourceWork(ctx, workKey, true)
			return handed, nil
		}
		endWork := beginResolveSourceWork(ctx, workKey)
		defer endWork()
		raw, _, err := r.runDetachedSourceFlight(ctx, workKey, sourceDebridAcquireTimeout, func(workCtx context.Context) (any, error) {
			outRel := rel
			if outRel.InfoHash == "" && outRel.MagnetURL == "" && (outRel.NZBURL != "" || outRel.TorrentRef != "") {
				resolved, err := r.resolveTorrent(workCtx, outRel)
				if err != nil {
					return nil, err
				}
				outRel = resolved
			}
			payloadBytes, err := r.debrid.Acquire(workCtx, outRel)
			if err != nil {
				return nil, err
			}
			var cachedBy []core.DebridServiceRef
			if p, err := debrid.DecodePayload(payloadBytes); err == nil && p.Provider != "" {
				if refLookup, ok := r.debrid.(debridServiceRefBackend); ok {
					if ref, ok := refLookup.ServiceRef(p.Provider, p.Kind); ok {
						cachedBy = []core.DebridServiceRef{ref}
					}
				} else {
					cachedBy = []core.DebridServiceRef{{ID: p.Provider, Name: p.Provider}}
				}
			}
			return []core.SourceCandidate{r.publicReleaseLinks(core.SourceCandidate{
				InfoHash:   outRel.InfoHash,
				Magnet:     outRel.MagnetURL,
				TorrentURL: cand.TorrentURL,
				TorrentRef: cand.TorrentRef,
				Cached:     true,
				CachedBy:   cachedBy,
			})}, nil
		}, func(res any) {
			if cands, ok := res.([]core.SourceCandidate); ok {
				r.storeSourceHandoff(workKey, cands)
			}
		})
		if err != nil {
			return nil, err
		}
		cands, _ := raw.([]core.SourceCandidate)
		return cloneSourceCandidates(cands), nil

	default:
		return nil, fmt.Errorf("kindresolver: unknown source query kind %q", q.Kind)
	}
}

func (r *KindResolver) loadAuthorized(ctx context.Context, viewer *core.Viewer, key core.RatingKey) (core.KindItem, core.Library, pluginitems.KindRecord, error) {
	if viewer == nil || viewer.ID <= 0 {
		return core.KindItem{}, core.Library{}, pluginitems.KindRecord{}, core.ErrNotFound
	}
	if r.authorize != nil {
		if err := r.authorize(ctx, viewer, key); err != nil {
			return core.KindItem{}, core.Library{}, pluginitems.KindRecord{}, err
		}
	}
	item, libID, err := r.items.GetByKey(ctx, key)
	if err != nil {
		return core.KindItem{}, core.Library{}, pluginitems.KindRecord{}, core.ErrNotFound
	}
	lib, err := r.libs.Get(ctx, libID)
	if err != nil || lib.Hidden || !viewer.AllowsLibrary(lib.ID) {
		return core.KindItem{}, core.Library{}, pluginitems.KindRecord{}, core.ErrNotFound
	}
	rec, err := r.items.GetKindByLibrary(ctx, libID)
	if err != nil {
		return core.KindItem{}, core.Library{}, pluginitems.KindRecord{}, core.ErrNotFound
	}
	if r.catalog != nil && !r.catalog.IsPluginLibraryActive(ctx, lib) {
		return core.KindItem{}, core.Library{}, pluginitems.KindRecord{}, core.ErrNotFound
	} else if r.catalog == nil && r.mgr != nil {
		pr, err := r.mgr.Get(ctx, rec.PluginID)
		if err != nil || !pr.Enabled {
			return core.KindItem{}, core.Library{}, pluginitems.KindRecord{}, core.ErrNotFound
		}
	}
	r.items.PinItemAsync(item.Ref)
	if r.authorize == nil && viewer.MaxContentRating != "" {
		cr := pluginitems.ItemContentRating(item.Fields)
		if cr != "" && contentrating.Exceeds(cr, viewer.MaxContentRating) {
			return core.KindItem{}, core.Library{}, pluginitems.KindRecord{}, core.ErrNotFound
		}
	}
	return item, lib, rec, nil
}

func (r *KindResolver) collectPlayableLeaves(ctx context.Context, rec pluginitems.KindRecord, parent core.KindItem) ([]core.KindItem, error) {
	if parent.Unavailable != nil {
		return nil, core.ErrNotAvailable
	}
	lv, _, ok := rec.Decl.Level(parent.Level)
	if ok && lv.Playable && parent.Playable {
		return []core.KindItem{parent}, nil
	}
	kindMedia := ResolveKindMediaClass(rec.Decl, rec.Decl.Present)
	parentMedia := rec.Decl.EffectiveLevelMedia(parent.Level, kindMedia)
	var leaves []core.KindItem
	queue := []core.ItemRef{parent.Ref}
	const maxLeaves = 2000
	for len(queue) > 0 && len(leaves) < maxLeaves {
		cur := queue[0]
		queue = queue[1:]
		cursor := ""
		for {
			page, err := r.items.Children(ctx, cur, cursor, 200)
			if err != nil {
				return nil, err
			}
			for _, child := range page.Items {
				if child.Unavailable != nil {
					continue
				}
				// Stay within the container's own media class when expanding
				// playable leaves (e.g. artist Play/Shuffle stays on audio
				// album/track levels and excludes video concerts).
				if rec.Decl.EffectiveLevelMedia(child.Level, kindMedia) != parentMedia {
					continue
				}
				clv, _, cok := rec.Decl.Level(child.Level)
				if cok && clv.Playable && child.Playable {
					leaves = append(leaves, child)
					if len(leaves) >= maxLeaves {
						break
					}
				} else {
					queue = append(queue, child.Ref)
				}
			}
			if page.NextCursor == "" || len(page.Items) == 0 || len(leaves) >= maxLeaves {
				break
			}
			cursor = page.NextCursor
		}
	}
	return leaves, nil
}

// skippedSources collects candidates that failed before a later one opened
// during one item open, so the resolver can decline to save a fallback as
// the item's resolution when an earlier candidate failed because the
// plugin's answer was wrong (#641).
type skippedSources struct {
	failures        []kindstream.SourceFailure
	attempts        []kindstream.SourceFailure
	anyPluginAnswer bool
}

func (s *skippedSources) resetAttempts() {
	if s == nil {
		return
	}
	s.attempts = nil
}

func (s *skippedSources) pluginAnswerFailed() bool {
	if s.anyPluginAnswer {
		return true
	}
	for _, f := range s.failures {
		if f.PluginAnswer() {
			return true
		}
	}
	return false
}

func (r *KindResolver) kindstreamDeps(ctx context.Context, rec pluginitems.KindRecord, lib core.Library, item core.KindItem, partIdx *int, skipped *skippedSources) kindstream.Deps {
	var quota blobcache.Quota
	if r.catalog != nil && lib.Key != "" {
		quota = r.catalog.QuotaFor(rec.PluginID, lib.Key)
	} else {
		quota = blobcache.Quota{
			MaxBytes: rec.Decl.Cache.MaxBytes,
			TTL:      parseKindDuration(rec.Decl.Cache.TTL, 0),
		}
	}
	var ns *blobcache.Namespace
	var writeLimits func() (int64, int64)
	if r.mgr != nil {
		writeLimits = sync.OnceValues(func() (int64, int64) {
			limitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			grants := r.mgr.SourceDataLimits(limitCtx, rec.PluginID)
			return grants.FetchBytes, min(grants.ArchiveMemberBytes, grants.ArchiveExpandedBytes)
		})
	}
	if r.blobs != nil && lib.Key != "" {
		r.blobs.BindPluginLibrary(rec.PluginID, lib.Key)
		ns = r.blobs.Namespace(lib.Key, quota)
	}
	var allowHost func(string) bool
	var secretFn func(context.Context, string) (string, error)
	if r.mgr != nil {
		// The byte source outlives the prepare request (the client fetches
		// the media later), so the allowlist check must not use the
		// request's cancellable context.
		allowCtx := context.WithoutCancel(ctx)
		allowHost = func(host string) bool {
			hctx, cancel := context.WithTimeout(allowCtx, 5*time.Second)
			defer cancel()
			return r.mgr.AllowNetworkHost(hctx, rec.PluginID, host)
		}
		host := r.mgr.HostFor(rec.PluginID)
		secretFn = func(sctx context.Context, name string) (string, error) {
			return host.SecretGet(sctx, name)
		}
	}
	defaultMIME := kindDefaultMIMEForLevel(rec.Decl, item.Level)
	defaultCategory := kindDefaultCategoryForLevel(rec.Decl, item.Level)
	var sourceRouter kindstream.SourceRouter
	if r.resolver != nil {
		sourceRouter = r.resolver
	}
	var itemDur time.Duration
	if partIdx != nil && *partIdx >= 0 {
		if parts := core.ExtractKindItemParts(item.Hints); *partIdx < len(parts) && parts[*partIdx].DurationSec > 0 {
			itemDur = time.Duration(parts[*partIdx].DurationSec * float64(time.Second))
		}
	}
	if itemDur <= 0 {
		itemDur = extractItemDuration(item, rec.Decl)
	}
	var routeTitle *core.Title
	if itemDur > 0 || item.Title != "" {
		routeTitle = &core.Title{
			Title:   item.Title,
			Runtime: itemDur,
		}
	}
	return kindstream.Deps{
		LimitRangeTransport: r.mgr.LimitRangeTransport,
		OpenFile: func(ctx context.Context, src core.PlayableSource) (kindstream.ByteSource, error) {
			s := &StreamSources{mgr: r.mgr}
			resolved, _, err := s.validateLocalFile(ctx, rec.PluginID, src.Path)
			var f *os.File
			if err == nil {
				f, err = s.openGrantedLocalFile(ctx, rec.PluginID, resolved)
			}
			if err != nil {
				if errors.Is(err, plugins.ErrPermissionDenied) || errors.Is(err, os.ErrNotExist) {
					r.invalidateLocalCandidates(ctx, item.Ref, partIdx)
				}
				return nil, err
			}
			info, err := f.Stat()
			if err != nil {
				f.Close()
				return nil, err
			}
			if !info.Mode().IsRegular() {
				f.Close()
				return nil, core.ErrSourceUnavailable
			}
			return &kindLocalFile{File: f, size: info.Size(), mime: src.MIME}, nil
		},
		HTTP:  r.http,
		Cache: ns,
		OpenRelease: func(octx context.Context, hint core.ReleaseHint) (core.MediaSource, error) {
			return r.openReleaseWithCategory(octx, hint, defaultCategory)
		},
		OpenReleaseSource: func(octx context.Context, src core.PlayableSource) (core.MediaSource, error) {
			return r.openReleaseForSourceWithCategory(octx, src, defaultMIME, defaultCategory, secretFn)
		},
		DefaultReleaseMIME:   defaultMIME,
		CandidateOpenTimeout: r.candidateOpenTimeout,
		Secret:               secretFn,
		AllowHost:            allowHost,
		CacheWriteLimits:     writeLimits,
		ItemIndex:            effectiveItemIndex(item.Index, partIdx),
		Backoff:              r.backoff,
		SourceRouter:         sourceRouter,
		SourceRelease: func(src core.PlayableSource) core.Release {
			return playableSourceRelease(src, item.Title)
		},
		Title: routeTitle,
		ProbeMedia: func(pctx context.Context, src core.PlayableSource, bs kindstream.ByteSource) (*core.MediaInfo, error) {
			return r.probeOpenByteSource(pctx, rec.PluginID, src, defaultMIME, bs)
		},
		OnSourceFailed: func(attempt, total int, src core.PlayableSource, took time.Duration, err error) {
			r.noteRefused(item, partIdx, src, err)
			if skipped != nil {
				skipped.attempts = append(skipped.attempts, kindstream.SourceFailure{Source: src, Err: err})
				if errors.Is(err, kindstream.ErrPluginAnswer) {
					skipped.anyPluginAnswer = true
				}
			}
			if r.log == nil {
				return
			}
			r.log.Warn("kind source open attempt failed",
				"plugin", rec.PluginID,
				"library", lib.Key,
				"item", item.ID,
				"attempt", attempt,
				"candidates", total,
				"source", logredact.Source(src.ID),
				"pattern", logredact.Source(src.Pattern),
				"took", took.Round(time.Millisecond),
				"err", err,
			)
		},
		OnSourceSkipped: func(failures []kindstream.SourceFailure, winning core.PlayableSource) {
			if skipped != nil {
				skipped.failures = append(skipped.failures, failures...)
			}
			for _, f := range failures {
				if r.log == nil {
					break
				}
				r.log.Warn("kind source failed to open; serving a later source",
					"plugin", rec.PluginID,
					"library", lib.Key,
					"item", item.ID,
					"source", logredact.Source(f.Source.ID),
					"pattern", logredact.Source(f.Source.Pattern),
					"winning", logredact.Source(winning.ID),
					"err", f.Err,
				)
			}
		},
	}
}

func (r *KindResolver) openItemByteSource(ctx context.Context, rec pluginitems.KindRecord, lib core.Library, item core.KindItem, partIdx *int, accept []string) (kindstream.ByteSource, error) {
	bs, _, err := r.openItemByteSourceExcluding(ctx, rec, lib, item, partIdx, accept, nil)
	return bs, err
}

func flightKeyForItem(ref core.ItemRef, partIdx *int) resolveFlightKey {
	return flightKeyForItemSource(ref, partIdx, "")
}

func flightKeyForItemSource(ref core.ItemRef, partIdx *int, source string) resolveFlightKey {
	fk := resolveFlightKey{ref: ref, part: -1, source: source}
	if partIdx != nil {
		fk.part = *partIdx
	}
	return fk
}

// savedWinnerForOpen applies the rule that admits the saved winner of
// plugin_resolutions to open step 1: a positive row that is not expired, or an
// expired usenet release the vault can still serve (W415), and that has not
// failed in playback. It does not look at exclusions or provider backoff.
func (r *KindResolver) savedWinnerForOpen(ctx context.Context, item core.KindItem, partIdx *int) (src core.PlayableSource, ok, expired bool, err error) {
	src, ok, expired, err = r.items.GetPartResolutionForOpen(ctx, item.Ref, partIdx)
	if err != nil || !ok {
		return src, false, expired, err
	}
	// Saving a candidate list can refresh the row TTL without refreshing the
	// saved source's own expiry.
	expired = expired || (src.ExpiresAt > 0 && r.now().Unix() >= src.ExpiresAt)
	if expired {
		// A provisional winner is not reopened past its expiry: one resolve
		// lets the plugin offer the better copy it was still looking for.
		ok = r.canReuseVaultedSource(src) && !src.Provisional
	} else {
		ok = !r.usenetPlaybackFailed(src)
	}
	return src, ok, expired, nil
}

// reopenableSavedWinner reports the saved winner an open of this item would
// reopen in step 1, so a caller can skip a resolve whose answer the open would
// not use. Read errors count as "none".
func (r *KindResolver) reopenableSavedWinner(ctx context.Context, item core.KindItem, partIdx *int) (core.PlayableSource, bool) {
	src, ok, _, err := r.savedWinnerForOpen(ctx, item, partIdx)
	if err != nil || !ok {
		return core.PlayableSource{}, false
	}
	refused := r.refused.get(refusedKey(item.Ref, partIdx), r.refusedNow())
	return src, !stereoKindSource(src, item.Title) && !sourceExcluded(src, item.Title, refused) && !r.isSourceBackingOff(src)
}

func (r *KindResolver) openItemByteSourceExcluding(ctx context.Context, rec pluginitems.KindRecord, lib core.Library, item core.KindItem, partIdx *int, accept, exclude []string) (_ kindstream.ByteSource, winner core.PlayableSource, err error) {
	var candidates []core.PlayableSource
	// Only the caller's own exclude marks the open as a failover in stats;
	// ids the host remembers from an earlier refusal do not.
	userFailover := len(exclude) > 0
	defer func() {
		r.recordKindDecision(ctx, rec.PluginID, item, winner, candidates, userFailover, err)
	}()
	if item.Unavailable != nil {
		return nil, core.PlayableSource{}, core.ErrNotAvailable
	}
	// A press of the item cuts short a background verification open of it.
	r.upgrader.notePress(item.Ref, partIdx)
	openStarted := time.Now()
	refusedKeyForItem := refusedKey(item.Ref, partIdx)
	remembered := r.refused.get(refusedKeyForItem, r.refusedNow())
	// On a user's own failover ("play another version") the remembered ids still
	// join exclude, but are not flagged as host-refused: the plugin must keep
	// its normal failover search.
	hostRefused := remembered
	if userFailover {
		hostRefused = nil
	}
	if len(remembered) > 0 {
		exclude = mergeExclude(exclude, remembered)
		if r.log != nil {
			r.log.Info("kindresolver: excluding sources the host refused earlier",
				"plugin", rec.PluginID,
				"library", lib.Key,
				"item", item.ID,
				"count", len(remembered),
			)
		}
	}
	skipped := &skippedSources{}
	ksDeps := r.kindstreamDeps(ctx, rec, lib, item, partIdx, skipped)
	fk := flightKeyForItem(item.Ref, partIdx)

	saveAndReturn := func(bs kindstream.ByteSource, winning core.PlayableSource) (kindstream.ByteSource, core.PlayableSource, error) {
		if winning.Size <= 0 && bs.Size() > 0 {
			winning.Size = bs.Size()
		}
		if winning.MIME == "" && bs.MIME() != "" {
			winning.MIME = bs.MIME()
		}
		// A fallback that opened only because an earlier candidate failed
		// on the plugin's own answer is not saved as the item's
		// resolution, and the broken candidate list is dropped so the next
		// play calls /resolve again instead of replaying cached candidates
		// (#641). A source whose declared digest is still verifying is not
		// saved either (#642).
		pluginBad := skipped.pluginAnswerFailed()
		if pluginBad {
			r.deleteCandidates(fk)
			if r.items != nil {
				_ = r.items.InvalidatePartResolution(ctx, item.Ref, partIdx)
			}
		}
		save := !pluginBad
		if dr, ok := bs.(kindstream.DigestReporter); ok {
			if declared, verified := dr.DigestState(); declared && !verified {
				save = false
			}
		}
		if save && r.items != nil {
			_ = r.items.SavePartResolution(ctx, item.Ref, partIdx, winning)
			if winning.Provisional {
				r.upgrader.maybeStart(ctx, r, rec, lib, item, partIdx, winning)
			}
		}
		return bs, winning, nil
	}

	// 1. Check persisted positive/negative resolution cache first so repeat
	// opens reuse a fresh source, or a previously opened NZB that the vault
	// still has. Respect explicit exclusions and provider backoff.
	var backingOffCached *core.PlayableSource
	var cachedBudgetExhausted bool
	var resolveAfterSavedFailure bool
	cachedSrc, ok, expired, err := r.savedWinnerForOpen(ctx, item, partIdx)
	if err != nil {
		return nil, core.PlayableSource{}, err
	}
	if ok {
		if r.stereoKindSource(rec.PluginID, cachedSrc, item.Title) || sourceExcluded(cachedSrc, item.Title, exclude) {
			_ = r.items.InvalidatePartResolution(ctx, item.Ref, partIdx)
		} else if r.isSourceBackingOff(cachedSrc) {
			if !expired {
				c := cachedSrc
				backingOffCached = &c
			}
		} else {
			openCtx, openCancel := withHardTimeout(ctx, r.candidateOpenTimeout)
			if expired {
				openCtx = newznab.WithVaultedPluginNZB(openCtx)
			}
			cachedStart := time.Now()
			bs, oerr := kindstream.Open(openCtx, cachedSrc, ksDeps)
			openCancel()
			if oerr == nil {
				if cachedSrc.Size <= 0 && bs.Size() > 0 {
					cachedSrc.Size = bs.Size()
					if cachedSrc.MIME == "" {
						cachedSrc.MIME = bs.MIME()
					}
					if !expired {
						_ = r.items.SavePartResolution(ctx, item.Ref, partIdx, cachedSrc)
					}
				}
				if cachedSrc.Provisional {
					r.upgrader.maybeStart(ctx, r, rec, lib, item, partIdx, cachedSrc)
				}
				return bs, cachedSrc, nil
			}
			r.noteRefused(item, partIdx, cachedSrc, oerr)
			if ctx.Err() != nil {
				return nil, core.PlayableSource{}, ctx.Err()
			}
			if r.log != nil {
				r.log.Warn("cached kind resolution failed to open; falling back to re-resolve",
					"plugin", rec.PluginID,
					"library", lib.Key,
					"item", item.ID,
					"source", logredact.Source(cachedSrc.ID),
					"pattern", logredact.Source(cachedSrc.Pattern),
					"took", time.Since(cachedStart).Round(time.Millisecond),
					"err", oerr,
				)
			}
			cachedBudgetExhausted = errors.Is(oerr, core.ErrBudgetExhausted)
			var grabRefusal *newznab.GrabRefusal
			// A vault miss invalidates the saved row. Keep expired rows on
			// transient open failures so a later play can still try the vault.
			if !expired || errors.Is(oerr, core.ErrSourceUnavailable) {
				_ = r.items.InvalidateExactResolution(ctx, item.Ref, partIdx)
			}
			if !errors.As(oerr, &grabRefusal) {
				r.deleteCandidates(fk)
				resolveAfterSavedFailure = true
			}
		}
	}

	// 2. On failover or provider backoff, try remaining candidates from the
	// stored candidate list of the original kind resolve before re-calling
	// the plugin runtime.
	if !resolveAfterSavedFailure && (len(exclude) > 0 || backingOffCached != nil) {
		if stored, hasStored, cerr := r.cachedCandidatesFor(ctx, item, partIdx); cerr == nil && hasStored {
			cands := r.filterAndOrderCandidates(rec.PluginID, stored, item.Title, exclude)
			hasReady := slices.ContainsFunc(cands, func(s core.PlayableSource) bool { return !r.isSourceBackingOff(s) })
			if len(cands) > 0 && (backingOffCached == nil || hasReady) {
				candidates = stored
				bs, winning, oerr := kindstream.OpenSources(ctx, cands, ksDeps)
				if oerr == nil {
					return saveAndReturn(bs, winning)
				}
				cachedBudgetExhausted = cachedBudgetExhausted || errors.Is(oerr, core.ErrBudgetExhausted)
			}
		}
	}

	// 3. Resolve (or re-resolve excluding failed releases) via the plugin.
	// On a normal (non-failover) open, reuse warm cached candidates first so
	// listing versions and then pressing Play only calls /resolve once.
	var result kindResolveResult
	remembered = r.refused.get(refusedKeyForItem, r.refusedNow())
	exclude = mergeExclude(exclude, remembered)
	if !userFailover {
		hostRefused = remembered
	}
	// A matching outcome from this request can carry a pending fallback.
	// Keep it even when the persisted winner and candidate cache went stale.
	if outcome, ok := ctx.Value(kindOpenResultKey{fk}).(kindOpenOutcome); ok && slices.Equal(outcome.exclude, exclude) {
		result, err = outcome.result, outcome.err
	} else if resolveAfterSavedFailure || len(exclude) > 0 {
		result, err = r.resolveSourcesFlight(withHostRefused(ctx, hostRefused), rec, lib, item, partIdx, "", accept, exclude)
	} else {
		result, err = r.resolveCandidates(ctx, rec, lib, item, partIdx, accept)
	}
	if err != nil {
		if backingOffCached != nil {
			bs, oerr := kindstream.Open(ctx, *backingOffCached, ksDeps)
			if oerr == nil {
				return saveAndReturn(bs, *backingOffCached)
			}
			cachedBudgetExhausted = cachedBudgetExhausted || errors.Is(oerr, core.ErrBudgetExhausted)
		}
		if cachedBudgetExhausted && errors.Is(err, core.ErrNotAvailable) {
			_ = r.items.InvalidatePartResolution(ctx, item.Ref, partIdx)
			return nil, core.PlayableSource{}, core.ErrBudgetExhausted
		}
		return nil, core.PlayableSource{}, err
	}

	candidates = result.sources
	cands := r.filterAndOrderCandidates(rec.PluginID, result.sources, item.Title, exclude)
	if len(cands) == 0 {
		if backingOffCached != nil {
			bs, oerr := kindstream.Open(ctx, *backingOffCached, ksDeps)
			if oerr == nil {
				return saveAndReturn(bs, *backingOffCached)
			}
			cachedBudgetExhausted = cachedBudgetExhausted || errors.Is(oerr, core.ErrBudgetExhausted)
		}
		if cachedBudgetExhausted {
			return nil, core.PlayableSource{}, core.ErrBudgetExhausted
		}
		return nil, core.PlayableSource{}, core.ErrNotAvailable
	}
	openStart := time.Now()
	skipped.resetAttempts()
	bs, winning, err := kindstream.OpenSources(ctx, cands, ksDeps)
	if err != nil {
		if pendingErr := r.tryPendingFallback(ctx, result.pendingFallback, skipped.attempts, len(cands)); pendingErr != nil {
			return nil, core.PlayableSource{}, pendingErr
		}
		if qbs, qwin, qerr, settled := r.settleUncachedReleases(ctx, skipped.attempts, ksDeps); settled {
			if qerr == nil {
				return saveAndReturn(qbs, qwin)
			}
			err = qerr
		}
		if refusedIDs := refusedAttemptIDs(skipped.attempts, item.Title); len(refusedIDs) > 0 {
			// A user failover already asked for a different version: no re-ask.
			if !userFailover && !errors.Is(err, core.ErrPreparing) && !errors.Is(err, core.ErrBudgetExhausted) {
				rExclude := mergeExclude(exclude, refusedIDs)
				rcands, took, rerr := r.reaskAfterRefusal(ctx, rec, lib, item, partIdx, accept, rExclude, mergeExclude(remembered, refusedIDs), openStarted)
				if len(rcands) > 0 {
					skipped.resetAttempts()
					skipped.anyPluginAnswer = false
					skipped.failures = nil
					rbs, rwin, roerr := kindstream.OpenSources(ctx, rcands, ksDeps)
					outcome := "opened"
					if roerr != nil {
						outcome = "failed: " + roerr.Error()
					}
					r.logReask(rec, lib, item, len(refusedIDs), len(rcands), took, outcome)
					if roerr == nil {
						r.deleteCandidates(fk)
						candidates = rcands
						return saveAndReturn(rbs, rwin)
					}
					skipped.anyPluginAnswer = true
				} else if took > 0 {
					outcome := "no new candidates"
					if rerr != nil {
						outcome = "failed: " + rerr.Error()
					}
					r.logReask(rec, lib, item, len(refusedIDs), 0, took, outcome)
				}
			}
		}
		if skipped.pluginAnswerFailed() {
			r.deleteCandidates(fk)
			if r.items != nil {
				_ = r.items.InvalidatePartResolution(ctx, item.Ref, partIdx)
			}
		}
		if r.log != nil {
			if errors.Is(err, core.ErrPreparing) {
				r.log.Info("kindresolver: release download queued; item preparing",
					"plugin", rec.PluginID,
					"library", lib.Key,
					"item", item.ID,
					"candidates", len(cands),
					"took", time.Since(openStart).Round(time.Millisecond),
					"err", err,
				)
			} else if errors.Is(err, core.ErrArchiveUnstreamable) {
				r.log.Warn("this archive format or compression method cannot be streamed",
					"plugin", rec.PluginID,
					"library", lib.Key,
					"item", item.ID,
					"candidates", len(cands),
					"took", time.Since(openStart).Round(time.Millisecond),
					"err", err,
				)
			} else {
				r.log.Warn("kindresolver: open kind sources failed",
					"plugin", rec.PluginID,
					"library", lib.Key,
					"item", item.ID,
					"candidates", len(cands),
					"took", time.Since(openStart).Round(time.Millisecond),
					"err", err,
				)
			}
		}
		return nil, core.PlayableSource{}, err
	}
	return saveAndReturn(bs, winning)
}

// reaskAfterRefusal asks the plugin once more, with the refused ids excluded,
// for other sources of an item whose answer the host just refused. It runs
// under its own short timeout so a plugin that must search from scratch cannot
// use up the rest of the press; the plugin call is cut off at the cap.
// hostRefused is the part of exclude the host refused itself; the plugin gets it
// as client.host_refused. It returns the filtered candidates, or none when
// there is no time left, the plugin fails or it offers nothing new. A zero duration means no re-ask was
// made.
func (r *KindResolver) reaskAfterRefusal(ctx context.Context, rec pluginitems.KindRecord, lib core.Library, item core.KindItem, partIdx *int, accept, exclude, hostRefused []string, openStarted time.Time) ([]core.PlayableSource, time.Duration, error) {
	if ctx.Err() != nil {
		return nil, 0, nil
	}
	start := time.Now()
	deadline, hasDeadline := ctx.Deadline()
	wait := refusedReaskWait(deadline.Sub(start), hasDeadline, start.Sub(openStarted))
	if wait <= 0 {
		return nil, 0, nil
	}
	rctx, cancel := context.WithDeadline(ctx, start.Add(wait))
	defer cancel()
	rctx = context.WithValue(rctx, resolveCallCapKey{}, wait)
	rctx = withHostRefused(rctx, hostRefused)
	result, err := r.resolveSourcesFlight(rctx, rec, lib, item, partIdx, "", accept, exclude)
	took := max(time.Since(start), time.Nanosecond)
	if err != nil {
		return nil, took, err
	}
	return r.filterAndOrderCandidates(rec.PluginID, result.sources, item.Title, exclude), took, nil
}

func (r *KindResolver) logReask(rec pluginitems.KindRecord, lib core.Library, item core.KindItem, refused, cands int, took time.Duration, outcome string) {
	if r.log == nil {
		return
	}
	r.log.Info("kindresolver: re-asked plugin after refused answer",
		"plugin", rec.PluginID,
		"library", lib.Key,
		"item", item.ID,
		"refused", refused,
		"candidates", cands,
		"took", took.Round(time.Millisecond),
		"outcome", outcome,
	)
}

func (r *KindResolver) debridCachedOnly() bool {
	if r == nil || r.debrid == nil {
		return true
	}
	if cfg, ok := r.debrid.(debridConfigBackend); ok {
		return cfg.Config().CachedOnly
	}
	if _, canQueue := r.debrid.(debridDownloadQueuer); canQueue {
		return false
	}
	return true
}

func (r *KindResolver) tryPendingFallback(ctx context.Context, fallback func() error, failures []kindstream.SourceFailure, total int) error {
	if fallback == nil || ctx.Err() != nil || !onDemandReleaseOpen(ctx) || total == 0 || len(failures) != total {
		return nil
	}
	ownerCachedOnly := r.debridCachedOnly()
	for _, f := range failures {
		if !isTorrentReleaseSource(f.Source) || !errors.Is(f.Err, core.ErrNotCached) {
			return nil
		}
		if !f.Source.Release.CachedOnly && (!ownerCachedOnly || errors.Is(f.Err, core.ErrDownloadQueued)) {
			return nil
		}
	}
	return fallback()
}

func (r *KindResolver) allowUncachedReleaseQueue(ctx context.Context) bool {
	return !r.debridCachedOnly() && onDemandReleaseOpen(ctx)
}

func onDemandReleaseOpen(ctx context.Context) bool {
	if core.IsBackgroundCheck(ctx) || core.IsSpeculative(ctx) || core.IsUnattendedSearch(ctx) {
		return false
	}
	switch core.IndexerPurpose(ctx) {
	case core.IndexerPurposeWarmup, core.IndexerPurposeAvailability, core.IndexerPurposeDetail, core.IndexerPurposeFeed:
		return false
	}
	return true
}

func preparingQueuedError(err error) error {
	return &core.PreparingError{
		RetryAfter: defaultDebridPrepareRetry,
		Err:        &core.UncachedError{Err: err, CachedOnly: false},
	}
}

func isTorrentReleaseSource(src core.PlayableSource) bool {
	pattern := strings.ToLower(strings.TrimSpace(src.Pattern))
	if pattern == "" && src.Release != nil && src.Container == nil {
		pattern = kindstream.PatternRelease
	}
	if pattern != kindstream.PatternRelease || src.Release == nil {
		return false
	}
	rel := src.Release
	if strings.TrimSpace(rel.InfoHash) != "" || strings.TrimSpace(rel.Magnet) != "" || strings.TrimSpace(rel.TorrentURL) != "" || rel.TorrentRef != "" {
		return true
	}
	if rel.Candidate != nil {
		return strings.TrimSpace(rel.Candidate.InfoHash) != "" ||
			strings.TrimSpace(rel.Candidate.Magnet) != "" ||
			strings.TrimSpace(rel.Candidate.TorrentURL) != "" || rel.Candidate.TorrentRef != ""
	}
	return false
}

func isPermanentReleaseFailure(err error) bool {
	for _, target := range []error{
		core.ErrReleaseRejected,
		core.ErrArchiveUnstreamable,
		core.ErrNoUsableFile,
		core.ErrArticleMissing,
		core.ErrArticleCorrupt,
		core.ErrWrongContent,
		kindstream.ErrPluginAnswer,
		archive.ErrMissingVolume,
		archive.ErrCorrupt,
		archive.ErrCompressed,
		archive.ErrEncrypted,
		archive.ErrSolid,
		archive.ErrUnsupported,
		nzb.ErrInvalid,
	} {
		if errors.Is(err, target) {
			return true
		}
	}
	return false
}

// settleUncachedReleases applies Ether's uncached-torrent policy after every
// candidate failed its cached-first open pass: if a candidate is already being
// followed as a queued download it answers preparing (ErrPreparing wrapping
// ErrDownloadQueued); otherwise, when every failure was either an uncached
// torrent or a permanent non-torrent failure, it honours the owner's "Cached
// torrents only" setting and per-release cachedOnly opt-out, queueing at most
// one uncached torrent download (trying up to maxKindQueueAttempts on refusal,
// stopping immediately on active-download limits or a ready/queued torrent).
func (r *KindResolver) settleUncachedReleases(ctx context.Context, failures []kindstream.SourceFailure, ksDeps kindstream.Deps) (kindstream.ByteSource, core.PlayableSource, error, bool) {
	if len(failures) == 0 || ctx.Err() != nil {
		return nil, core.PlayableSource{}, nil, false
	}
	var (
		uncached          []int
		queuedErr         error
		otherNonPermanent bool
	)
	for i, f := range failures {
		if isTorrentReleaseSource(f.Source) && errors.Is(f.Err, core.ErrNotCached) {
			if errors.Is(f.Err, core.ErrDownloadQueued) && !f.Source.Release.CachedOnly && queuedErr == nil {
				queuedErr = f.Err
			}
			uncached = append(uncached, i)
			continue
		}
		if !isPermanentReleaseFailure(f.Err) {
			otherNonPermanent = true
		}
	}
	if queuedErr != nil {
		return nil, core.PlayableSource{}, preparingQueuedError(queuedErr), true
	}
	if len(uncached) == 0 || otherNonPermanent {
		return nil, core.PlayableSource{}, nil, false
	}

	var (
		errs      []error
		queueable []int
	)
	for _, i := range uncached {
		f := failures[i]
		ferr := f.Err
		if f.Source.Release.CachedOnly && errors.Is(ferr, core.ErrDownloadQueued) {
			ferr = core.ErrNotCached
		}
		errs = append(errs, ferr)
		if errors.Is(f.Err, core.ErrPrivateUncached) || f.Source.Release.CachedOnly {
			continue
		}
		queueable = append(queueable, i)
	}

	ownerCachedOnly := r.debridCachedOnly()
	out := &core.UncachedError{
		Err:        errors.Join(errs...),
		CachedOnly: ownerCachedOnly && len(queueable) > 0,
	}
	if len(queueable) == 0 || !r.allowUncachedReleaseQueue(ctx) {
		return nil, core.PlayableSource{}, out, true
	}
	if _, canQueue := r.debrid.(debridDownloadQueuer); !canQueue {
		return nil, core.PlayableSource{}, out, true
	}

	qDeps := ksDeps
	qDeps.OnSourceFailed = nil
	qDeps.OnSourceSkipped = nil
	var refused []error
	for n, i := range queueable {
		if n == maxKindQueueAttempts {
			break
		}
		cand := failures[i].Source
		candCtx := withReleaseQueueMode(ctx)
		var candCancel context.CancelFunc
		if ksDeps.CandidateOpenTimeout > 0 {
			candCtx, candCancel = context.WithTimeout(candCtx, ksDeps.CandidateOpenTimeout)
		}
		bs, qerr := kindstream.Open(candCtx, cand, qDeps)
		if candCancel != nil {
			candCancel()
		}
		if qerr == nil {
			return bs, cand, nil, true
		}
		if ctx.Err() != nil {
			return nil, core.PlayableSource{}, ctx.Err(), true
		}
		if errors.Is(qerr, core.ErrDownloadQueued) {
			return nil, core.PlayableSource{}, preparingQueuedError(qerr), true
		}
		refused = append(refused, qerr)
		if errors.Is(qerr, core.ErrDownloadLimit) {
			break
		}
	}
	out.Err = errors.Join(refused...)
	if !errors.Is(out.Err, core.ErrDownloadRefused) {
		out.Err = fmt.Errorf("%w: %w", core.ErrDownloadRefused, out.Err)
	}
	return nil, core.PlayableSource{}, out, true
}

func (r *KindResolver) storeCandidates(fk resolveFlightKey, sources []core.PlayableSource) {
	if r == nil || len(sources) == 0 {
		return
	}
	now := r.now()
	exp := now.Add(defaultKindCandidateCacheTTL)
	for _, s := range sources {
		if s.ExpiresAt > 0 {
			sExp := time.Unix(s.ExpiresAt, 0)
			if sExp.After(now) && sExp.Before(exp) {
				exp = sExp
			}
		}
	}
	cloned := slices.Clone(sources)
	r.candMu.Lock()
	defer r.candMu.Unlock()
	for k, v := range r.candCache {
		if !now.Before(v.expiresAt) {
			delete(r.candCache, k)
		}
	}
	if _, exists := r.candCache[fk]; !exists && len(r.candCache) >= maxKindCandidateCacheEntries {
		var oldestKey resolveFlightKey
		var oldestAt time.Time
		first := true
		for k, v := range r.candCache {
			if first || v.storedAt.Before(oldestAt) {
				oldestKey = k
				oldestAt = v.storedAt
				first = false
			}
		}
		if !first {
			delete(r.candCache, oldestKey)
		}
	}
	r.candCache[fk] = cachedKindCandidates{
		sources:   cloned,
		expiresAt: exp,
		storedAt:  now,
	}
}

func (r *KindResolver) cachedCandidates(fk resolveFlightKey) ([]core.PlayableSource, bool) {
	if r == nil {
		return nil, false
	}
	now := r.now()
	r.candMu.Lock()
	defer r.candMu.Unlock()
	entry, ok := r.candCache[fk]
	if !ok {
		return nil, false
	}
	if !now.Before(entry.expiresAt) {
		delete(r.candCache, fk)
		return nil, false
	}
	return slices.Clone(entry.sources), true
}

func (r *KindResolver) invalidateLocalCandidates(ctx context.Context, ref core.ItemRef, partIdx *int) {
	if v, _ := ctx.Value(upgradeVerifyKey{}).(bool); v {
		return // a background verification open must not touch the item's candidates
	}
	r.deleteCandidates(flightKeyForItem(ref, partIdx))
	if r.items != nil {
		_ = r.items.InvalidateExactResolution(ctx, ref, partIdx)
	}
}

func (r *KindResolver) deleteCandidates(fk resolveFlightKey) {
	if r == nil {
		return
	}
	r.candMu.Lock()
	delete(r.candCache, fk)
	delete(r.detailMissUntil, fk)
	r.candMu.Unlock()
}

func (r *KindResolver) detailMissActive(fk resolveFlightKey) bool {
	if r == nil {
		return false
	}
	now := r.now()
	r.candMu.Lock()
	defer r.candMu.Unlock()
	until, ok := r.detailMissUntil[fk]
	if !ok {
		return false
	}
	if !now.Before(until) {
		delete(r.detailMissUntil, fk)
		return false
	}
	return true
}

func (r *KindResolver) noteDetailMiss(fk resolveFlightKey) {
	if r == nil {
		return
	}
	now := r.now()
	r.candMu.Lock()
	defer r.candMu.Unlock()
	if r.detailMissUntil == nil {
		r.detailMissUntil = make(map[resolveFlightKey]time.Time)
	}
	for k, u := range r.detailMissUntil {
		if !now.Before(u) {
			delete(r.detailMissUntil, k)
		}
	}
	if len(r.detailMissUntil) >= maxKindCandidateCacheEntries {
		clear(r.detailMissUntil)
	}
	r.detailMissUntil[fk] = now.Add(kindDetailMissCooloff)
}

func (r *KindResolver) speculativeSourceBudgetPaused(ctx context.Context) bool {
	if r == nil || !core.SpeculativeIndexerWork(ctx) {
		return false
	}
	purpose := core.IndexerPurpose(ctx)
	now := r.now()
	r.specBudgetMu.Lock()
	until := r.specBudgetUntil[purpose]
	r.specBudgetMu.Unlock()
	return now.Before(until)
}

func (r *KindResolver) noteSpeculativeSourceBudgetExhausted(ctx context.Context) {
	if r == nil || !core.SpeculativeIndexerWork(ctx) {
		return
	}
	purpose := core.IndexerPurpose(ctx)
	r.specBudgetMu.Lock()
	if r.specBudgetUntil == nil {
		r.specBudgetUntil = make(map[string]time.Time)
	}
	r.specBudgetUntil[purpose] = r.now().Add(speculativeSourceBudgetCooloff)
	r.specBudgetMu.Unlock()
}

// cachedCandidatesFor checks the in-memory candidate cache first and falls
// back to the persisted plugin_resolutions.candidates column. Expired sources
// are filtered against r.now() so tests with fake clocks expire cleanly.
func (r *KindResolver) cachedCandidatesFor(ctx context.Context, item core.KindItem, partIdx *int) ([]core.PlayableSource, bool, error) {
	fk := flightKeyForItem(item.Ref, partIdx)
	nowUnix := r.now().Unix()
	filterLive := func(srcs []core.PlayableSource) []core.PlayableSource {
		live := make([]core.PlayableSource, 0, len(srcs))
		for _, s := range srcs {
			if s.ExpiresAt > 0 && nowUnix >= s.ExpiresAt {
				continue
			}
			// A Usenet release that already failed in playback is not
			// offered again from the cached candidate list (#665): the
			// check and real playback must agree.
			if r.usenetPlaybackFailed(s) {
				continue
			}
			live = append(live, s)
		}
		return live
	}
	if cached, ok := r.cachedCandidates(fk); ok {
		if live := filterLive(cached); len(live) > 0 {
			return live, true, nil
		}
		r.deleteCandidates(fk)
	}
	if r.items != nil {
		stored, ok, err := r.items.GetPartCandidates(ctx, item.Ref, partIdx)
		if err != nil {
			return nil, ok, err
		}
		if ok {
			if live := filterLive(stored); len(live) > 0 {
				r.storeCandidates(fk, live)
				return live, true, nil
			}
		}
	}
	return nil, false, nil
}

// kindOpenResultKey carries a resolved candidate list into subsequent lookup
// and open for the same item and part within a playback request.
type kindOpenResultKey struct{ resolveFlightKey }

type kindOpenOutcome struct {
	exclude []string
	result  kindResolveResult
	err     error
}

// resolveCandidates returns the cached candidate list when fresh (or an active
// negative cache error), calling the plugin's /resolve only on a cache miss.
func (r *KindResolver) resolveCandidates(ctx context.Context, rec pluginitems.KindRecord, lib core.Library, item core.KindItem, partIdx *int, accept []string) (kindResolveResult, error) {
	if outcome, ok := ctx.Value(kindOpenResultKey{flightKeyForItem(item.Ref, partIdx)}).(kindOpenOutcome); ok && len(outcome.exclude) == 0 {
		return outcome.result, outcome.err
	}
	if sources, ok, err := r.cachedCandidatesFor(ctx, item, partIdx); ok {
		return kindResolveResult{sources: sources}, err
	}
	return r.resolveSourcesFlight(ctx, rec, lib, item, partIdx, "", accept, nil)
}

func (r *KindResolver) resolveCandidateList(ctx context.Context, rec pluginitems.KindRecord, lib core.Library, item core.KindItem, partIdx *int, accept []string) ([]core.PlayableSource, error) {
	result, err := r.resolveCandidates(ctx, rec, lib, item, partIdx, accept)
	return result.sources, err
}

func (r *KindResolver) isUsenetBackingOff() bool {
	if r == nil {
		return false
	}
	if r.usenetServing != nil && !r.usenetServing() {
		return true
	}
	return r.resolver != nil && r.resolver.UsenetBackingOff()
}

func (r *KindResolver) isSourceBackingOff(src core.PlayableSource) bool {
	if r == nil {
		return false
	}
	src = kindstream.NormalizeNZBSource(src)
	if (src.Pattern == "" || strings.EqualFold(strings.TrimSpace(src.Pattern), kindstream.PatternRelease)) && src.Release != nil {
		rel, err := releaseFromHint(*src.Release, "")
		if err == nil && rel.Protocol == core.ProtocolUsenet && rel.InfoHash == "" && rel.MagnetURL == "" {
			return r.isUsenetBackingOff()
		}
		return false
	}
	if src.URL != "" && r.backoff != nil {
		return r.backoff.IsBackingOff(src.URL)
	}
	return false
}

func (r *KindResolver) filterAndOrderCandidates(pluginID string, sources []core.PlayableSource, defaultTitle string, exclude []string) []core.PlayableSource {
	if len(sources) == 0 {
		return nil
	}
	nowUnix := r.now().Unix()
	ready := make([]core.PlayableSource, 0, len(sources))
	backingOff := make([]core.PlayableSource, 0)
	for _, src := range sources {
		if src.ExpiresAt > 0 && nowUnix >= src.ExpiresAt {
			continue
		}
		if r.stereoKindSource(pluginID, src, defaultTitle) || sourceExcluded(src, defaultTitle, exclude) {
			continue
		}
		if r.isSourceBackingOff(src) {
			backingOff = append(backingOff, src)
		} else {
			ready = append(ready, src)
		}
	}
	return append(ready, backingOff...)
}

func parsePreparingReply(body []byte) error {
	var pending plugins.PendingReply
	if len(body) > 0 {
		_ = json.Unmarshal(body, &pending)
	}
	return core.PreparingFromPending(pending.RetryInMS)
}

// stripKindURLIDs drops the NZB-URL release ids the plugin must not see.
func stripKindURLIDs(ids []string) []string {
	return slices.DeleteFunc(slices.Clone(ids), func(id string) bool {
		return strings.HasPrefix(id, "kind:http://") || strings.HasPrefix(id, "kind:https://")
	})
}

func (r *KindResolver) callPluginResolve(ctx context.Context, rec pluginitems.KindRecord, lib core.Library, item core.KindItem, partIdx *int, source string, accept, exclude []string) (_ kindResolveResult, err error) {
	defer func() { err = logredact.SourceError(err) }()
	pr, err := r.mgr.Get(ctx, rec.PluginID)
	if err != nil || !pr.Enabled || !pr.Manifest.HasCapability(plugins.CapKindResolver) {
		return kindResolveResult{}, core.ErrSourceUnavailable
	}
	var clientMap map[string]any
	hostRefused, _ := ctx.Value(hostRefusedKey{}).([]string)
	upgradeAsk, _ := ctx.Value(upgradeAskKey{}).(bool)
	if len(accept) > 0 || len(exclude) > 0 || len(hostRefused) > 0 || upgradeAsk {
		clientMap = make(map[string]any, 4)
		if upgradeAsk {
			clientMap["upgrade"] = true
		}
		if len(accept) > 0 {
			clientMap["accept"] = accept
		}
		if len(exclude) > 0 {
			clientMap["exclude"] = stripKindURLIDs(exclude)
		}
		if refused := stripKindURLIDs(hostRefused); len(refused) > 0 {
			// The subset of exclude the host refused itself, so the plugin
			// can tell it from a user's failover.
			clientMap["host_refused"] = refused
		}
	}
	body, err := json.Marshal(core.KindResolveRequest{
		LibraryKey: lib.Key,
		Item:       item,
		PartIndex:  partIdx,
		Source:     source,
		Client:     clientMap,
	})
	if err != nil {
		return kindResolveResult{}, err
	}
	body, err = r.NormalizeStoredReleaseLinks(ctx, body)
	if err != nil {
		return kindResolveResult{}, err
	}
	fk := flightKeyForItemSource(item.Ref, partIdx, source)
	fk.background = core.SpeculativeIndexerWork(ctx) || core.IsBackgroundCheck(ctx)
	searchState := resolveSearchStateFrom(ctx)
	if searchState == nil {
		ctx, searchState = withResolveSearchState(ctx)
	}
	ctx = plugins.WithResolveSliceHook(ctx, searchState.beginSlice)
	unit := resolveUnitKey{pluginID: rec.PluginID, library: lib.Key, parent: item.ParentID}
	if !item.Playable {
		unit.parent = ""
	}
	releaseUnit := func() {}
	if !upgradeAsk {
		// An upgrade ask never takes the unit gate: a press of a sibling
		// track must not wait behind it.
		releaseUnit, err = r.acquireResolveUnit(ctx, unit)
	}
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return kindResolveResult{}, err
		}
		// A sibling's resolve of the same unit outlasted this call's
		// budget: the unit is still resolving, not unavailable.
		return kindResolveResult{}, &core.PreparingError{RetryAfter: time.Second}
	}
	req := plugins.Request{Method: "POST", Path: "/ether/v1/kinds/" + rec.KindKey + "/resolve", Body: body}
	call := r.mgr.Call
	if cap, _ := ctx.Value(resolveCallCapKey{}).(time.Duration); cap > 0 {
		searchState.beginSlice()
		call = r.mgr.CallSingleSlice
	}
	resp, err := call(ctx, rec.PluginID, req)
	releaseUnit()
	if err != nil {
		if errors.Is(err, core.ErrJobsBusy) {
			return kindResolveResult{}, err
		}
		if errors.Is(err, plugins.ErrBusy) {
			return kindResolveResult{}, fmt.Errorf("%w: %w", core.ErrSourceUnavailable, err)
		}
		var we *wasm.Error
		if errors.Is(err, context.Canceled) {
			return kindResolveResult{}, err
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return kindResolveResult{}, searchState.searchError(core.PreparingFromPending(2000), "timed out")
		}
		if errors.As(err, &we) && we.Status == wasm.StatusTimeout {
			if r.allowTimeoutPreparing(fk, searchState) {
				return kindResolveResult{}, core.PreparingFromPending(2000)
			}
			return kindResolveResult{}, searchState.searchError(core.PreparingFromPending(2000), "timed out")
		}
		return kindResolveResult{}, fmt.Errorf("%w: %v", core.ErrSourceUnavailable, err)
	}
	fallback := resp.PendingFallback()
	if resp.Status == http.StatusAccepted && fallback == nil {
		if searchState.indexerLookupLimitHit() {
			return kindResolveResult{}, core.ErrSourceUnavailable
		}
		if searchState.shouldReportBudgetSkip() && !searchState.hasPending() {
			r.clearResolveProgress(fk)
			return kindResolveResult{}, core.ErrBudgetExhausted
		}
		return kindResolveResult{}, parsePreparingReply(resp.Body)
	}
	if resp.Status == http.StatusNotFound {
		var pending plugins.PendingReply
		if json.Unmarshal(resp.Body, &pending) == nil && pending.Pending {
			return kindResolveResult{}, core.PreparingFromPending(pending.RetryInMS)
		}
		return r.emptyKindResolve(ctx, rec, lib, item, partIdx, fk, searchState, len(exclude) > 0, resp.Body)
	}
	if resp.Status != http.StatusOK && resp.Status != http.StatusAccepted {
		return kindResolveResult{}, fmt.Errorf("%w: resolver status %d", core.ErrSourceUnavailable, resp.Status)
	}
	var resolved core.KindResolveResponse
	if err := json.Unmarshal(resp.Body, &resolved); err != nil {
		return kindResolveResult{}, fmt.Errorf("%w: invalid resolver payload: %v", core.ErrSourceUnavailable, err)
	}
	if resolved.Pending && fallback == nil {
		if searchState.indexerLookupLimitHit() {
			return kindResolveResult{}, core.ErrSourceUnavailable
		}
		return kindResolveResult{}, core.PreparingFromPending(resolved.RetryInMS)
	}
	resolvedParts := resolved.Parts
	if len(resolvedParts) == 0 && len(resolved.Sources) > 0 {
		for _, src := range resolved.Sources {
			if len(src.Parts) > 0 {
				resolvedParts = src.Parts
				break
			}
		}
	}
	if len(resolvedParts) > 0 && partIdx == nil && r.items != nil {
		_, _ = r.items.SaveParts(ctx, item.Ref, resolvedParts, "resolve")
	}
	var rejectedFile error
	sources := resolved.Sources[:0]
	for _, src := range resolved.Sources {
		if strings.EqualFold(strings.TrimSpace(src.Pattern), kindstream.PatternFile) {
			local := &StreamSources{mgr: r.mgr}
			_, _, err := local.validateLocalFile(ctx, rec.PluginID, src.Path)
			if errors.Is(err, plugins.ErrPermissionDenied) {
				rejectedFile = err
				continue
			}
			if err != nil {
				return kindResolveResult{}, err
			}
		}
		sources = append(sources, src)
	}
	resolved.Sources = sources
	if len(resolved.Sources) == 0 && rejectedFile != nil {
		return kindResolveResult{}, errors.Join(core.ErrSourceUnavailable, rejectedFile)
	}
	if len(resolved.Sources) == 0 {
		return r.emptyKindResolve(ctx, rec, lib, item, partIdx, fk, searchState, len(exclude) > 0, resp.Body)
	}
	if err := r.validateNoRawSecretsInHeaders(ctx, pr.ID, pr.Manifest.Ether.Permissions.Secrets, resolved.Sources); err != nil {
		return kindResolveResult{}, err
	}
	if resolved.TTLSec > 0 {
		exp := r.now().Add(time.Duration(resolved.TTLSec) * time.Second).Unix()
		for i := range resolved.Sources {
			if resolved.Sources[i].ExpiresAt == 0 {
				resolved.Sources[i].ExpiresAt = exp
			}
		}
	}
	r.clearResolveProgress(fk)
	return kindResolveResult{sources: resolved.Sources, pendingFallback: fallback}, nil
}

// validateNoRawSecretsInHeaders rejects resolver headers whose value equals or
// embeds a stored plugin secret, enforcing the {secret:name} placeholder rule.
func (r *KindResolver) validateNoRawSecretsInHeaders(ctx context.Context, pluginID string, secretNames []string, sources []core.PlayableSource) error {
	if r.mgr == nil || len(secretNames) == 0 {
		return nil
	}
	hasHeaders := false
	for _, src := range sources {
		if len(src.Headers) > 0 {
			hasHeaders = true
			break
		}
	}
	if !hasHeaders {
		return nil
	}
	host := r.mgr.HostFor(pluginID)
	var rawSecrets []string
	for _, name := range secretNames {
		if val, err := host.SecretGet(ctx, name); err == nil && val != "" {
			rawSecrets = append(rawSecrets, val)
		}
	}
	if len(rawSecrets) == 0 {
		return nil
	}
	for _, src := range sources {
		for hk, hv := range src.Headers {
			for _, raw := range rawSecrets {
				if hv == raw || strings.Contains(hv, raw) {
					return fmt.Errorf("%w: resolver header %q contains raw secret value; use {secret:name} placeholder", core.ErrSourceUnavailable, hk)
				}
			}
		}
	}
	return nil
}

func releaseFromHint(hint core.ReleaseHint, defaultTitle string) (core.Release, error) {
	var rel core.Release
	fileIndex := hint.FileIndex
	file := strings.TrimSpace(hint.File)
	if hint.Candidate != nil {
		if fileIndex == nil {
			fileIndex = hint.Candidate.FileIndex
		}
		file = firstNonEmpty(file, strings.TrimSpace(hint.Candidate.File))
	}
	if fileIndex != nil && *fileIndex < 0 {
		return core.Release{}, fmt.Errorf("release fileIndex must be non-negative")
	}
	if fileIndex != nil || file != "" {
		rel.Target = &core.ReleaseTarget{
			FileIndex:     fileIndex,
			ExactFile:     file,
			AllowNonVideo: true,
		}
	}
	var torrentURL string
	if hint.Candidate != nil {
		rel.InfoHash = strings.ToLower(strings.TrimSpace(hint.Candidate.InfoHash))
		rel.MagnetURL = strings.TrimSpace(hint.Candidate.Magnet)
		torrentURL = strings.TrimSpace(hint.Candidate.TorrentURL)
		rel.TorrentRef = hint.Candidate.TorrentRef
		rel.NZBURL = strings.TrimSpace(hint.Candidate.NZBURL)
		rel.NZBRef = strings.TrimSpace(hint.Candidate.NZBRef)
		rel.Name = hint.Candidate.Title
		rel.Size = hint.Candidate.Size
		rel.Seeders = hint.Candidate.Seeders
		rel.Indexer = hint.Candidate.Indexer
		rel.IndexerID = hint.Candidate.IndexerID
		rel.Category = hint.Candidate.Category
		rel.FileCount = max(hint.Candidate.FileCount, len(hint.Candidate.Files))
	}
	if hint.FileCount > rel.FileCount {
		rel.FileCount = hint.FileCount
	}
	if h := strings.ToLower(strings.TrimSpace(hint.InfoHash)); h != "" {
		rel.InfoHash = h
	}
	if m := strings.TrimSpace(hint.Magnet); m != "" {
		rel.MagnetURL = m
	}
	if hint.TorrentRef != "" {
		rel.TorrentRef = hint.TorrentRef
	}
	if t := strings.TrimSpace(hint.TorrentURL); t != "" {
		torrentURL = t
	}
	if ref := strings.TrimSpace(hint.NZBRef); ref != "" {
		rel.NZBRef = ref
	}
	if u := strings.TrimSpace(hint.NZBURL); u != "" {
		rel.NZBURL = u
	}
	if strings.HasPrefix(strings.ToLower(torrentURL), "magnet:") {
		if rel.MagnetURL == "" {
			rel.MagnetURL = torrentURL
		}
		torrentURL = ""
	}
	if rel.InfoHash == "" && rel.MagnetURL != "" {
		if h := newznab.InfoHashFromMagnet(rel.MagnetURL); h != "" {
			rel.InfoHash = h
		}
	}
	switch {
	case rel.InfoHash != "" || rel.MagnetURL != "" || torrentURL != "" || rel.TorrentRef != "":
		rel.Protocol = core.ProtocolTorrent
		if torrentURL != "" {
			// Core's torrent resolvers (newznab/cardigann) read the torrent
			// download/page link from Release.NZBURL while Protocol is Torrent.
			rel.NZBURL = torrentURL
		} else {
			rel.NZBURL = ""
		}
	case rel.NZBURL != "" || rel.NZBRef != "":
		rel.Protocol = core.ProtocolUsenet
	case pluginReleaseOf(&hint) != nil:
		ref := hint.Candidate.PluginRelease
		rel.Protocol = "direct"
		rel.Indexer = firstNonEmpty(rel.Indexer, ref.Plugin)
		rel.GUID = fmt.Sprintf("plugin:%s:lazy:%s", ref.Plugin, ref.ID)
	}
	assignKindReleaseID(&rel)
	if rel.Name == "" {
		rel.Name = firstNonEmpty(hint.FileHint, defaultTitle, rel.InfoHash, "kind-release")
		rel.DisplayName = new("")
	}
	return rel, nil
}

func assignKindReleaseID(rel *core.Release) {
	identity := firstNonEmpty(rel.InfoHash, rel.NZBURL, rel.MagnetURL, rel.GUID)
	if ref := firstNonEmpty(rel.NZBRef, rel.TorrentRef); identity == "" && ref != "" {
		identity = fmt.Sprintf("%x", sha256.Sum256([]byte(ref)))
	}
	rel.ID = "kind:" + identity
	if rel.Target != nil {
		target := *rel.Target
		// Keep the existing file selection hash independent of the pack alias.
		target.PackID = ""
		selection, _ := json.Marshal(&target)
		target.PackID = rel.ID
		rel.Target = &target
		rel.ID += fmt.Sprintf(":file:%x", sha256.Sum256(selection))
	}
}

func kindDefaultCategoryForLevel(decl plugins.MediaKindMeta, level string) int {
	if lv, _, ok := decl.Level(level); ok {
		switch strings.ToLower(strings.TrimSpace(lv.Media)) {
		case "video":
			return 2000
		case "music":
			return 3000
		case "audiobook":
			return 3030
		case "book":
			return 7000
		case "podcast", "photo":
			return 0
		}
	}
	return kindDefaultCategory(decl)
}

func kindDefaultCategory(decl plugins.MediaKindMeta) int {
	switch strings.ToLower(strings.TrimSpace(string(decl.Media))) {
	case "music":
		return 3000
	case "audiobook":
		return 3030
	case "book":
		return 7000
	}
	if decl.Present.MediaBrowser != nil {
		switch strings.ToLower(strings.TrimSpace(decl.Present.MediaBrowser.CollectionType)) {
		case "movies":
			return 2000
		case "tvshows":
			return 5000
		case "music":
			return 3000
		case "audiobooks":
			return 3030
		case "books":
			return 7000
		}
	}
	if decl.Present.Plex != nil {
		switch strings.ToLower(strings.TrimSpace(decl.Present.Plex.Base)) {
		case "movie":
			return 2000
		case "show":
			return 5000
		case "artist":
			return 3000
		}
	}
	return 0
}

func kindDefaultMIMEForLevel(decl plugins.MediaKindMeta, level string) string {
	if lv, _, ok := decl.Level(level); ok {
		switch strings.ToLower(strings.TrimSpace(lv.Media)) {
		case "video":
			return ""
		case "music", "audiobook", "podcast":
			return "audio/*"
		case "book":
			return "application/epub+zip"
		case "photo":
			return "image/*"
		}
	}
	return kindDefaultMIME(decl)
}

func kindDefaultMIME(decl plugins.MediaKindMeta) string {
	// The kind-level media class is the source of truth; per-app
	// presentations are only consulted when a manifest does not declare one.
	switch strings.ToLower(strings.TrimSpace(string(decl.Media))) {
	case "music", "audiobook", "podcast":
		return "audio/*"
	case "book":
		return "application/epub+zip"
	case "photo":
		return "image/*"
	case "video":
		return ""
	}
	if decl.Present.MediaBrowser != nil {
		switch strings.ToLower(strings.TrimSpace(decl.Present.MediaBrowser.CollectionType)) {
		case "music", "audiobooks":
			return "audio/*"
		case "books":
			return "application/epub+zip"
		case "photos":
			return "image/*"
		}
	}
	if decl.Present.Plex != nil {
		switch strings.ToLower(strings.TrimSpace(decl.Present.Plex.Base)) {
		case "artist":
			return "audio/*"
		case "photo":
			return "image/*"
		}
	}
	return ""
}

func releaseFromSource(src core.PlayableSource, defaultTitle, fallbackMIME string) (core.Release, error) {
	src = kindstream.NormalizeNZBSource(src)
	if src.Release == nil {
		return core.Release{}, core.ErrSourceUnavailable
	}
	rel, err := releaseFromHint(*src.Release, defaultTitle)
	if err != nil {
		return core.Release{}, err
	}
	if rel.DisplayName != nil {
		rel.DisplayName = new(strings.TrimSpace(src.Label))
	}
	effMIME := nzb.NormalizeMIME(src.MIME)
	if effMIME == "" {
		effMIME = nzb.NormalizeMIME(fallbackMIME)
	}
	var member string
	var memberIdx *int
	var track *core.TrackHint
	if src.Container != nil {
		if strings.TrimSpace(src.Release.File) == "" && strings.TrimSpace(src.Release.FileHint) != "" {
			// release.fileHint names the archive file inside the release while
			// src.Container selects the member inside that archive (#709).
			member = strings.TrimSpace(src.Release.FileHint)
		} else {
			member = strings.TrimSpace(src.Container.Member)
			memberIdx = src.Container.MemberIndex
		}
	} else {
		member = strings.TrimSpace(src.Release.FileHint)
	}
	if src.Release.Track != nil && (src.Release.Track.Number > 0 || strings.TrimSpace(src.Release.Track.Title) != "") {
		t := *src.Release.Track
		t.Title = strings.TrimSpace(t.Title)
		track = &t
	}
	if !strings.HasPrefix(effMIME, "video/") {
		if rel.Target != nil {
			if effMIME != "" {
				rel.Target.MIME = effMIME
			}
			if member != "" {
				rel.Target.Member = member
			}
			if memberIdx != nil {
				rel.Target.MemberIndex = memberIdx
			}
			if track != nil {
				rel.Target.Track = track
			}
		} else if nzb.IsNonVideoMIME(effMIME) || member != "" || memberIdx != nil || track != nil {
			rel.Target = &core.ReleaseTarget{
				AllowNonVideo: true,
				Member:        member,
				MemberIndex:   memberIdx,
				Track:         track,
				MIME:          effMIME,
			}
		}
	}
	if rel.Target != nil {
		assignKindReleaseID(&rel)
	}
	return rel, nil
}

func stereoKindSource(src core.PlayableSource, title string) bool {
	return releaseparse.IsStereo(releaseparse.StereoLayout(playableSourceRelease(src, title), "", core.MediaInfo{}))
}

func (r *KindResolver) stereoKindSource(pluginID string, src core.PlayableSource, title string) bool {
	if info, ok := r.cachedSourceProbe(pluginID, src, "", 0); ok {
		if video := info.Video(); video != nil && video.Stereo3D != "" {
			return releaseparse.IsStereo(video.Stereo3D)
		}
	}
	return stereoKindSource(src, title)
}

func playableSourceRelease(src core.PlayableSource, defaultTitle string) core.Release {
	if strings.EqualFold(strings.TrimSpace(src.Pattern), kindstream.PatternRelease) && src.Release != nil {
		if rel, err := releaseFromSource(src, defaultTitle, ""); err == nil {
			if rel.Size <= 0 && src.Size > 0 {
				rel.Size = src.Size
			}
			rel.FileName = firstNonEmpty(src.Release.File, src.Release.FileHint)
			rel.Info = releaseparse.Parse(firstNonEmpty(rel.Name, rel.FileName, src.Label))
			if cand := src.Release.Candidate; cand != nil {
				if cand.Resolution > 0 {
					rel.Info.Height = cand.Resolution
				}
				if cand.Codec != "" && rel.Info.VideoCodec == "" {
					rel.Info.VideoCodec = strings.ToLower(strings.TrimSpace(cand.Codec))
				}
				if cand.Source != "" && rel.Info.Source == core.SourceUnknown {
					rel.Info.Source = kindReleaseSource(cand.Source)
				}
			}
			return rel
		}
	}
	containerSeed, _ := json.Marshal(src.Container)
	seed := fmt.Sprintf("%s|%s|%s|%s",
		strings.ToLower(strings.TrimSpace(src.Pattern)),
		strings.TrimSpace(src.URL),
		strings.TrimSpace(src.Path),
		string(containerSeed),
	)
	if blob := strings.TrimSpace(src.BlobRef); blob != "" {
		seed += "|blob:" + blob
	} else if strings.TrimSpace(src.URL) == "" && strings.TrimSpace(src.Path) == "" && src.Container == nil && strings.TrimSpace(src.ID) != "" {
		seed += "|id:" + strings.TrimSpace(src.ID)
	}
	sum := sha256.Sum256([]byte(seed))
	name := firstNonEmpty(src.Label, defaultTitle, "kind-stream")
	synthetic := strings.TrimSpace(src.Label) == ""
	parseName := firstNonEmpty(src.Label, src.Path, src.URL)
	if strings.EqualFold(strings.TrimSpace(src.Pattern), kindstream.PatternFile) {
		name = filepath.Base(strings.TrimSpace(src.Path))
		parseName = name
		synthetic = false
	}
	filename := strings.TrimSpace(src.Path)
	if filename == "" && src.Container != nil {
		filename = src.Container.Member
	}
	if filename == "" && src.URL != "" {
		if u, err := url.Parse(src.URL); err == nil {
			filename = u.Path
		}
	}
	rel := core.Release{
		FileName: filename,
		ID:       "kind:src:" + hex.EncodeToString(sum[:8]),
		Name:     name,
		Protocol: core.ProtocolHTTP,
		Size:     src.Size,
		Info:     releaseparse.Parse(parseName),
	}
	if synthetic {
		rel.DisplayName = new("")
	}
	return rel
}

func (r *KindResolver) openRelease(ctx context.Context, hint core.ReleaseHint) (core.MediaSource, error) {
	return r.openReleaseWithCategory(ctx, hint, 0)
}

func (r *KindResolver) openReleaseWithCategory(ctx context.Context, hint core.ReleaseHint, fallbackCategory int) (core.MediaSource, error) {
	if r.engine == nil {
		return nil, core.ErrSourceUnavailable
	}
	if hint.CachedOnly && isReleaseQueueMode(ctx) {
		ctx = withoutReleaseQueueMode(ctx)
	}
	rel, err := releaseFromHint(hint, "")
	if err != nil {
		return nil, err
	}
	if ref := pluginReleaseOf(&hint); ref != nil && rel.Protocol == "direct" {
		return r.openPluginRelease(ctx, *ref, rel, "")
	}
	if rel.Category == 0 && fallbackCategory != 0 {
		rel.Category = fallbackCategory
	}
	return r.openPreparedRelease(ctx, rel)
}

func (r *KindResolver) openReleaseForSource(ctx context.Context, src core.PlayableSource, fallbackMIME string, secretFn func(context.Context, string) (string, error)) (core.MediaSource, error) {
	return r.openReleaseForSourceWithCategory(ctx, src, fallbackMIME, 0, secretFn)
}

func (r *KindResolver) openReleaseForSourceWithCategory(ctx context.Context, src core.PlayableSource, fallbackMIME string, fallbackCategory int, secretFn func(context.Context, string) (string, error)) (core.MediaSource, error) {
	if r.engine == nil {
		return nil, core.ErrSourceUnavailable
	}
	if src.Release != nil && src.Release.CachedOnly && isReleaseQueueMode(ctx) {
		ctx = withoutReleaseQueueMode(ctx)
	}
	rel, err := releaseFromSource(src, "", fallbackMIME)
	if err != nil {
		return nil, err
	}
	if ref := pluginReleaseOf(src.Release); ref != nil && rel.Protocol == "direct" {
		return r.openPluginRelease(ctx, *ref, rel, firstNonEmpty(src.MIME, fallbackMIME))
	}
	if rel.Category == 0 && fallbackCategory != 0 {
		rel.Category = fallbackCategory
	}
	if rel.Protocol == core.ProtocolUsenet && rel.Target != nil && rel.Target.AllowNonVideo && secretFn != nil {
		pwSecret := ""
		if src.Container != nil && strings.TrimSpace(src.Container.PasswordSecret) != "" {
			pwSecret = strings.TrimSpace(src.Container.PasswordSecret)
		} else if src.Release != nil {
			pwSecret = strings.TrimSpace(src.Release.PasswordSecret)
		}
		if pwSecret != "" {
			pw, err := secretFn(ctx, pwSecret)
			if err != nil {
				return nil, err
			}
			rel.Target.ArchivePassword = pw
		}
	}
	return r.openPreparedRelease(ctx, rel)
}

// usenetListing is what a release_files flight hands to its callers.
// Bounds on an attached release_files wait capped by SourceQuery.TimeoutMS.
const (
	releaseFilesWaitMargin = 1500 * time.Millisecond
	releaseFilesWaitFloor  = 250 * time.Millisecond
)

// releaseFilesWaitBudget is how long an attached Usenet release_files call may
// wait for its listing: timeoutMS, but no more than the context deadline minus
// a 1.5 s margin, and at least 250 ms. It returns 0 (no cap, today's
// behaviour) when timeoutMS is not positive.
func releaseFilesWaitBudget(ctx context.Context, now time.Time, timeoutMS int) time.Duration {
	if timeoutMS <= 0 {
		return 0
	}
	wait := time.Duration(timeoutMS) * time.Millisecond
	if dl, ok := ctx.Deadline(); ok {
		if left := dl.Sub(now) - releaseFilesWaitMargin; left < wait {
			wait = left
		}
	}
	return max(wait, releaseFilesWaitFloor)
}

type usenetListing struct {
	files        []core.ReleaseFile
	probeSkipped bool
}

type releaseFilesNoteKey struct{}

// releaseFilesNote carries whether a release_files call skipped the content
// probe from the resolver back to ResolveSourcesWithResult.
type releaseFilesNote struct{ probeSkipped atomic.Bool }

func withReleaseFilesNote(ctx context.Context) (context.Context, *releaseFilesNote) {
	n := &releaseFilesNote{}
	return context.WithValue(ctx, releaseFilesNoteKey{}, n), n
}

func noteReleaseFilesProbeSkipped(ctx context.Context, skipped bool) {
	if n, _ := ctx.Value(releaseFilesNoteKey{}).(*releaseFilesNote); n != nil && skipped {
		n.probeSkipped.Store(true)
	}
}

func (r *KindResolver) listNZBFiles(ctx context.Context, releaseID string, data []byte, skipProbe bool) ([]core.ReleaseFile, core.ReleaseListStats, error) {
	// ListFilesWith is used for full listings too so the stats (probe time)
	// are reported whether or not the probe was skipped.
	if lister, ok := r.engine.(interface {
		ListFilesWith(context.Context, string, []byte, bool) ([]core.ReleaseFile, core.ReleaseListStats, error)
	}); ok {
		files, stats, err := lister.ListFilesWith(ctx, releaseID, data, skipProbe)
		if err == nil {
			return files, stats, nil
		}
		if !errors.Is(err, core.ErrNotAvailable) {
			return nil, stats, err
		}
	}
	if lister, ok := r.engine.(interface {
		ListFiles(context.Context, string, []byte) ([]core.ReleaseFile, error)
	}); ok {
		files, err := lister.ListFiles(ctx, releaseID, data)
		if err == nil {
			return files, core.ReleaseListStats{}, nil
		}
		if !errors.Is(err, core.ErrNotAvailable) {
			return nil, core.ReleaseListStats{}, err
		}
	}
	doc, err := nzb.Parse(data)
	if err != nil {
		return nil, core.ReleaseListStats{}, err
	}
	files := make([]core.ReleaseFile, len(doc.Files))
	for i, f := range doc.Files {
		files[i] = core.ReleaseFile{
			Index:           i,
			Path:            f.StableName(),
			Size:            f.EstimatedDecodedBytes(),
			SizeApproximate: true,
		}
	}
	return files, core.ReleaseListStats{}, nil
}

func (r *KindResolver) resolveTorrent(ctx context.Context, rel core.Release) (core.Release, error) {
	var resolved core.Release
	var err error
	if r.pluginNZBs != nil {
		resolved, err = r.pluginNZBs.ResolvePluginTorrent(ctx, rel)
	} else {
		tr, ok := r.indexer.(debrid.TorrentResolver)
		if !ok {
			return rel, fmt.Errorf("kindresolver: torrent %q has no info hash: %w", rel.Name, core.ErrReleaseRejected)
		}
		resolved, err = tr.ResolveTorrent(ctx, rel)
	}
	if err != nil {
		return rel, err
	}
	resolved.Protocol = core.ProtocolTorrent
	resolved.ScopedQueueKey, resolved.ScopedQueueLimit = rel.ScopedQueueKey, rel.ScopedQueueLimit
	if resolved.Size <= 0 {
		resolved.Size = rel.Size
	}
	if resolved.FileCount < rel.FileCount {
		resolved.FileCount = rel.FileCount
	}
	if resolved.InfoHash != "" {
		assignKindReleaseID(&resolved)
	}
	return resolved, nil
}

type linkAuthStripper interface {
	StripLinkAuth(core.Release) core.Release
}

// stripReleaseAuth removes indexer-owned credentials from rel.NZBURL and
// recomputes the release and pack IDs so logs, vault aliases, and Usenet-check
// caches stay key-less even when a plugin hands back a legacy keyed link.
func (r *KindResolver) stripReleaseAuth(rel core.Release) core.Release {
	if r == nil || r.indexer == nil || strings.TrimSpace(rel.NZBURL) == "" {
		return rel
	}
	s, ok := r.indexer.(linkAuthStripper)
	if !ok {
		return rel
	}
	stripped := s.StripLinkAuth(rel)
	if stripped.NZBURL != rel.NZBURL {
		assignKindReleaseID(&stripped)
	}
	return stripped
}

// stripCandidateAuth removes indexer-owned credentials from cand's NZBURL and
// TorrentURL so plugins never receive or persist indexer API keys.
func (r *KindResolver) stripCandidateAuth(cand core.SourceCandidate) core.SourceCandidate {
	if r == nil || r.indexer == nil {
		return cand
	}
	s, ok := r.indexer.(linkAuthStripper)
	if !ok {
		return cand
	}
	if strings.TrimSpace(cand.NZBURL) != "" {
		cand.NZBURL = s.StripLinkAuth(core.Release{
			NZBURL:    cand.NZBURL,
			Indexer:   cand.Indexer,
			IndexerID: cand.IndexerID,
			Protocol:  core.ProtocolUsenet,
		}).NZBURL
	}
	if strings.TrimSpace(cand.TorrentURL) != "" {
		cand.TorrentURL = s.StripLinkAuth(core.Release{
			NZBURL:    cand.TorrentURL,
			Indexer:   cand.Indexer,
			IndexerID: cand.IndexerID,
			Protocol:  core.ProtocolTorrent,
		}).NZBURL
	}
	return cand
}

func (r *KindResolver) openPreparedRelease(ctx context.Context, rel core.Release) (_ core.MediaSource, err error) {
	defer func() { err = logredact.SourceError(err) }()
	start := time.Now()
	rel = r.stripReleaseAuth(rel)
	if rel.Protocol == core.ProtocolTorrent || rel.InfoHash != "" || rel.MagnetURL != "" {
		if r.debrid == nil {
			return nil, core.ErrSourceUnavailable
		}
		rel.Protocol = core.ProtocolTorrent
		queueMode := isReleaseQueueMode(ctx)
		if r.log != nil {
			r.log.Info("kindresolver: opening release", "release", logredact.Source(rel.ID), "name", logredact.Source(rel.Name), "protocol", rel.Protocol, "queue", queueMode)
		}
		acqCtx, acqCancel := withHardTimeout(ctx, r.engineOpenTimeout)
		defer acqCancel()
		if rel.InfoHash == "" && rel.MagnetURL == "" && (rel.NZBURL != "" || rel.TorrentRef != "") {
			resolved, err := r.resolveTorrent(acqCtx, rel)
			if err != nil {
				if r.log != nil {
					r.log.Warn("kindresolver: release open failed", "release", logredact.Source(rel.ID), "name", logredact.Source(rel.Name), "protocol", rel.Protocol, "stage", "resolve_torrent", "took", time.Since(start).Round(time.Millisecond), "err", logredact.SourceError(err))
				}
				return nil, err
			}
			rel = resolved
		}
		var (
			payload []byte
			err     error
		)
		if queueMode {
			q, canQueue := r.debrid.(debridDownloadQueuer)
			if !canQueue || !r.allowUncachedReleaseQueue(ctx) {
				return nil, fmt.Errorf("%q: %w", rel.Name, core.ErrNotCached)
			}
			payload, err = q.QueueDownload(acqCtx, rel)
			if err != nil {
				if r.log != nil {
					if errors.Is(err, core.ErrDownloadQueued) {
						r.log.Info("kindresolver: release download queued", "release", logredact.Source(rel.ID), "name", logredact.Source(rel.Name), "protocol", rel.Protocol, "took", time.Since(start).Round(time.Millisecond), "err", logredact.SourceError(err))
					} else {
						r.log.Warn("kindresolver: release open failed", "release", logredact.Source(rel.ID), "name", logredact.Source(rel.Name), "protocol", rel.Protocol, "stage", "debrid_queue", "took", time.Since(start).Round(time.Millisecond), "err", logredact.SourceError(err))
					}
				}
				return nil, err
			}
		} else {
			payload, err = r.debrid.Acquire(acqCtx, rel)
			if err != nil {
				if r.log != nil {
					if errors.Is(err, core.ErrDownloadQueued) {
						r.log.Info("kindresolver: queued release still downloading", "release", logredact.Source(rel.ID), "name", logredact.Source(rel.Name), "protocol", rel.Protocol, "took", time.Since(start).Round(time.Millisecond), "err", logredact.SourceError(err))
					} else {
						r.log.Warn("kindresolver: release open failed", "release", logredact.Source(rel.ID), "name", logredact.Source(rel.Name), "protocol", rel.Protocol, "stage", "debrid_acquire", "took", time.Since(start).Round(time.Millisecond), "err", logredact.SourceError(err))
					}
				}
				return nil, err
			}
		}
		openStart := time.Now()
		openCtx, openCancel := withHardTimeout(ctx, r.engineOpenTimeout)
		defer openCancel()
		ms, err := r.engine.Open(openCtx, rel.ID, payload)
		if err != nil {
			if r.log != nil {
				r.log.Warn("kindresolver: release open failed", "release", logredact.Source(rel.ID), "name", logredact.Source(rel.Name), "protocol", rel.Protocol, "stage", "engine_open", "took", time.Since(start).Round(time.Millisecond), "err", logredact.SourceError(err))
			}
			return nil, err
		}
		if r.log != nil {
			r.log.Info("kindresolver: opened release", "release", logredact.Source(rel.ID), "name", logredact.Source(rel.Name), "protocol", rel.Protocol, "open_took", time.Since(openStart).Round(time.Millisecond), "took", time.Since(start).Round(time.Millisecond), "size", ms.Size())
		}
		return ms, nil
	}
	if rel.NZBURL != "" || rel.NZBRef != "" {
		if r.indexer == nil && r.pluginNZBs == nil {
			return nil, core.ErrSourceUnavailable
		}
		rel.Protocol = core.ProtocolUsenet
		releaseKey := candidateNZBKey(core.SourceCandidate{NZBURL: rel.NZBURL, NZBRef: rel.NZBRef})
		rejectKey := kindGrabRejectKey(rel)
		if r.pluginNZBs == nil {
			if refusal := r.grabRejects.lookup(rejectKey, r.now()); refusal != nil {
				return nil, refusal
			}
		}
		if r.log != nil {
			r.log.Info("kindresolver: opening release", "release", logredact.Source(rel.ID), "name", logredact.Source(rel.Name), "protocol", rel.Protocol)
		}
		fetchStart := time.Now()
		fetchCtx, fetchCancel := withHardTimeout(ctx, r.nzbFetchTimeout)
		fetch := r.fetchPluginNZB
		watchHealth := r.resolver != nil && releasehealth.PlaybackContext(ctx)
		if watchHealth {
			fetch = func(ctx context.Context, rel core.Release) ([]byte, error) {
				return r.resolver.FetchPlaybackNZB(ctx, rel, r.fetchPluginNZB)
			}
		}
		nzbData, err := fetch(fetchCtx, rel)
		fetchCancel()
		fetchTook := time.Since(fetchStart)
		if err != nil {
			now := r.now()
			if refusal := newznab.ClassifyGrabRefusal(err, now); refusal != nil {
				if r.pluginNZBs == nil {
					r.grabRejects.record(rejectKey, now, refusal.RetryAt)
				}
				return nil, refusal
			}
			if r.log != nil {
				r.log.Warn("kindresolver: release open failed", "release", logredact.Source(rel.ID), "name", logredact.Source(rel.Name), "protocol", rel.Protocol, "stage", "fetch_nzb", "took", fetchTook.Round(time.Millisecond), "err", logredact.SourceError(err))
			}
			return nil, err
		}
		originalNZB := nzbData
		var nzbHash, contentID string
		switch {
		case rel.Target == nil:
			nzbHash = hashNZBBytes(nzbData)
			contentID, _, _, _ = nzb.InspectContent(nzbData)
		default:
			selector := usenetFileSelector(rel.Target.FileIndex, rel.Target.ExactFile)
			releaseKey = scopedUsenetKey(releaseKey, selector)
			// The plugin NZB vault returns the full descriptor. A legacy
			// indexer may already have narrowed an explicit target.
			if selector != "" && (r.pluginNZBs != nil || !bytes.Contains(nzbData, []byte(nzb.MetaNonVideo))) {
				nzbHash = scopedUsenetKey(hashNZBBytes(nzbData), selector)
			}
		}
		if rel.Target != nil && rel.Target.AllowNonVideo {
			prepared, perr := ensureNonVideoNZB(nzbData, rel.Target)
			if errors.Is(perr, core.ErrWrongContent) && rel.Target.ExactFile != "" && debrid.NeedsExactFileNaming(nzbData, rel.Target) {
				if namer, ok := r.engine.(debrid.PackNamer); ok {
					nameCtx, nameCancel := withHardTimeout(ctx, r.engineOpenTimeout)
					named, nerr := namer.NameFiles(nameCtx, rel.ID, nzbData)
					nameCancel()
					if nerr == nil {
						prepared, perr = ensureNonVideoNZB(named, rel.Target)
					} else if !errors.Is(nerr, core.ErrNotAvailable) {
						perr = nerr
					}
				}
			}
			if perr != nil {
				if r.log != nil {
					r.log.Warn("kindresolver: release open failed", "release", logredact.Source(rel.ID), "name", logredact.Source(rel.Name), "protocol", rel.Protocol, "stage", "prepare_nzb", "took", time.Since(start).Round(time.Millisecond), "err", logredact.SourceError(perr))
				}
				return nil, perr
			}
			nzbData = prepared
		}
		openStart := time.Now()
		openCtx, openCancel := withHardTimeout(ctx, r.engineOpenTimeout)
		open := func(ctx context.Context) (core.MediaSource, error) { return r.engine.Open(ctx, rel.ID, nzbData) }
		var ms core.MediaSource
		if watchHealth {
			ms, err = r.resolver.OpenPlaybackNZB(openCtx, rel, originalNZB, open)
		} else {
			ms, err = open(openCtx)
		}
		openCancel()
		openTook := time.Since(openStart)
		if err != nil {
			r.recordUsenetPlaybackFailure(releaseKey, nzbHash, contentID, err)
			if r.log != nil {
				r.log.Warn("kindresolver: release open failed", "release", logredact.Source(rel.ID), "name", logredact.Source(rel.Name), "protocol", rel.Protocol, "stage", "engine_open", "fetch_took", fetchTook.Round(time.Millisecond), "open_took", openTook.Round(time.Millisecond), "took", time.Since(start).Round(time.Millisecond), "err", logredact.SourceError(err))
			}
			return nil, err
		}
		if r.log != nil {
			r.log.Info("kindresolver: opened release", "release", logredact.Source(rel.ID), "name", logredact.Source(rel.Name), "protocol", rel.Protocol, "fetch_took", fetchTook.Round(time.Millisecond), "open_took", openTook.Round(time.Millisecond), "took", time.Since(start).Round(time.Millisecond), "size", ms.Size())
		}
		return r.wrapUsenetPlaybackSource(ms, releaseKey, nzbHash, contentID), nil
	}
	return nil, core.ErrSourceUnavailable
}

// ensureNonVideoNZB attaches ether-nonvideo metadata (and narrows explicit file
// targets) when the underlying core.Indexer returned a raw NZB directly instead
// of passing through debrid.Indexer.FetchNZB.
func ensureNonVideoNZB(data []byte, target *core.ReleaseTarget) ([]byte, error) {
	if target == nil || !target.AllowNonVideo {
		return data, nil
	}
	if bytes.Contains(data, []byte(nzb.MetaNonVideo)) {
		return data, nil
	}
	if !bytes.Contains(bytes.ToLower(data), []byte("<nzb")) {
		return data, nil
	}
	return debrid.EpisodeNZB(data, target)
}

func extractItemDuration(item core.KindItem, decl plugins.MediaKindMeta) time.Duration {
	if len(item.Fields) == 0 {
		return 0
	}
	parseNum := func(raw json.RawMessage) int64 {
		var n float64
		if err := json.Unmarshal(raw, &n); err == nil && n > 0 {
			return int64(n)
		}
		var s string
		if err := json.Unmarshal(raw, &s); err == nil {
			if f, perr := strconv.ParseFloat(strings.TrimSpace(s), 64); perr == nil && f > 0 {
				return int64(f)
			}
		}
		return 0
	}
	for _, fd := range decl.Fields {
		if fd.Type == "duration" {
			if raw, ok := item.Fields[fd.Key]; ok {
				if sec := parseNum(raw); sec > 0 {
					return time.Duration(sec) * time.Second
				}
			}
		}
	}
	for _, key := range []string{"duration", "durationSec", "runtime"} {
		if raw, ok := item.Fields[key]; ok {
			if sec := parseNum(raw); sec > 0 {
				return time.Duration(sec) * time.Second
			}
		}
	}
	return 0
}

func extractItemSizeAndMIME(item core.KindItem, decl plugins.MediaKindMeta) (int64, string) {
	if len(item.Fields) == 0 {
		return 0, ""
	}
	var size int64
	var mime string
	parseNum := func(raw json.RawMessage) int64 {
		var n float64
		if err := json.Unmarshal(raw, &n); err == nil && n > 0 {
			return int64(n)
		}
		var s string
		if err := json.Unmarshal(raw, &s); err == nil {
			if v, perr := strconv.ParseInt(strings.TrimSpace(s), 10, 64); perr == nil && v > 0 {
				return v
			}
		}
		return 0
	}
	for _, fd := range decl.Fields {
		if fd.Type == "bytes" {
			if raw, ok := item.Fields[fd.Key]; ok {
				if v := parseNum(raw); v > 0 {
					size = v
					break
				}
			}
		}
	}
	if size == 0 {
		for _, key := range []string{"size", "sizeBytes", "byteSize"} {
			if raw, ok := item.Fields[key]; ok {
				if v := parseNum(raw); v > 0 {
					size = v
					break
				}
			}
		}
	}
	for _, key := range []string{"mime", "mimeType", "contentType"} {
		if raw, ok := item.Fields[key]; ok {
			var s string
			if err := json.Unmarshal(raw, &s); err == nil && strings.TrimSpace(s) != "" {
				mime = strings.TrimSpace(s)
				break
			}
		}
	}
	return size, mime
}

type kindLocalFile struct {
	*os.File
	size int64
	mime string
}

func (f *kindLocalFile) Size() int64  { return f.size }
func (f *kindLocalFile) Name() string { return filepath.Base(f.File.Name()) }
func (f *kindLocalFile) MIME() string {
	if strings.TrimSpace(f.mime) == "" {
		return "application/octet-stream"
	}
	return f.mime
}

func effectiveItemIndex(itemIdx int, partIdx *int) int {
	if partIdx != nil && *partIdx >= 0 && itemIdx == 0 {
		return *partIdx
	}
	return itemIdx
}

type partDefaultByteSource struct {
	kindstream.ByteSource
	name string
	mime string
}

func (p *partDefaultByteSource) Name() string {
	if p.name != "" {
		return p.name
	}
	return p.ByteSource.Name()
}

func (p *partDefaultByteSource) MIME() string {
	if p.mime != "" {
		return p.mime
	}
	return p.ByteSource.MIME()
}

func (p *partDefaultByteSource) ReadAtContext(ctx context.Context, buf []byte, off int64) (int, error) {
	if cr, ok := p.ByteSource.(core.ContextReaderAt); ok {
		return cr.ReadAtContext(ctx, buf, off)
	}
	return p.ByteSource.ReadAt(buf, off)
}

func (p *partDefaultByteSource) UnwrapByteSource() kindstream.ByteSource {
	return p.ByteSource
}

func unwrapKindMediaSource(bs kindstream.ByteSource) core.MediaSource {
	if p, ok := bs.(*partDefaultByteSource); ok {
		bs = p.ByteSource
	}
	return kindstream.UnwrapMediaSource(bs)
}

func withPartDefaults(bs kindstream.ByteSource, part core.KindItemPart, itemTitle string) kindstream.ByteSource {
	name := bs.Name()
	if name == "" {
		name = firstNonEmpty(part.Name, itemTitle)
	}
	mime := bs.MIME()
	if (mime == "" || mime == "application/octet-stream") && part.MIME != "" {
		mime = part.MIME
	}
	if name == bs.Name() && mime == bs.MIME() {
		return bs
	}
	return &partDefaultByteSource{ByteSource: bs, name: name, mime: mime}
}

type preopenedSequence struct {
	kindstream.ByteSource
	name    string
	cleanup func() error
}

func (p *preopenedSequence) Name() string {
	if p.name != "" {
		return p.name
	}
	return p.ByteSource.Name()
}

func (p *preopenedSequence) ReadAtContext(ctx context.Context, buf []byte, off int64) (int, error) {
	if cr, ok := p.ByteSource.(core.ContextReaderAt); ok {
		return cr.ReadAtContext(ctx, buf, off)
	}
	return p.ByteSource.ReadAt(buf, off)
}

func (p *preopenedSequence) Close() error {
	err1 := p.ByteSource.Close()
	var err2 error
	if p.cleanup != nil {
		err2 = p.cleanup()
	}
	if err1 != nil {
		return err1
	}
	return err2
}
