// Package playback implements core.Playback: it binds a user, a client and a
// title to a resolved, open release, enforces stream limits, serves the
// source to clients (direct play) and to ffmpeg (a loopback HTTP server),
// fails over to another release mid-stream when articles go missing, and
// protects the releases of live and in-progress titles in the segment cache.
//
// Sessions are internal and mutable; every PlaySession handed out is a
// snapshot. Read media bytes through ServeRange or InputURL rather than a
// snapshot's Source, which is closed when a failover swaps it.
package playback

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/braedonsaunders/ether/internal/clusterbus"
	"github.com/braedonsaunders/ether/internal/config"
	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/events"
	"github.com/braedonsaunders/ether/internal/store"
	"github.com/braedonsaunders/ether/internal/vault"
)

// Deps are the components playback orchestrates. Resolver, Engine,
// Transcoder, Catalog and SelectProfile are required.
type Deps struct {
	OpenResolution  func(context.Context, *core.Resolution) (core.MediaSource, error)
	CheckResolution func(context.Context, *core.Resolution) error
	AugmentMedia    func(context.Context, *core.Title, *core.User, *core.Resolution, core.MediaSource, *core.MediaInfo) // synchronous enrichment before publishing a generation
	// NativeProbe, when set, reads stream parameters straight from the
	// source's container headers before falling back to Transcoder.Probe.
	// It must return an error unless every decision-relevant field is
	// exact. NativeTrailer later fills facts kept at the file tail.
	NativeProbe   func(context.Context, core.MediaSource) (*core.MediaInfo, error)
	NativeTrailer func(context.Context, core.MediaSource, *core.MediaInfo) bool
	Resolver      core.Resolver
	Engine        core.Engine
	Transcoder    core.Transcoder
	Catalog       core.Catalog
	// Cache, when set, receives pins for live and in-progress releases.
	Cache core.SegmentCache
	// State, when set, tells which titles are in progress (cache protection).
	State core.State
	// SelectProfile picks the quality profile for the title's media and client.
	SelectProfile func(caps core.ClientCaps, user *core.User, media string) core.QualityProfile
	// SelectTitleProfile shares library-aware policy with resolution and version lists.
	SelectTitleProfile func(caps core.ClientCaps, user *core.User, key core.RatingKey) core.QualityProfile
	// HLSLookup finds the HLS session fed by a playback session, for
	// mid-stream failover. Defaults to Transcoder.Session(sessionID).
	HLSLookup func(sessionID string) (core.HLSSession, bool)
	// FetchNZB optionally downloads an alternate's NZB so failover can try
	// Resolution.Alternates directly; without it failover asks the resolver
	// again with the tried releases excluded.
	FetchNZB func(ctx context.Context, r core.Release) ([]byte, error)
	// Aligner, when set, maps failover timestamps between releases by
	// dialogue timing; it gets a short timeout and any miss falls back to
	// duration-based AlignTime.
	Aligner core.TimelineAligner
	// DB holds the playback_resume table; nil disables resume records.
	DB       *sql.DB
	Logger   *slog.Logger
	Timeline func(TimelineEvent)
	// Cluster, when set (clustered nodes only; requires DB), mirrors this
	// node's sessions into playback_live_sessions and applies stream limits
	// across the cluster. Nil keeps everything in this process.
	Cluster clusterbus.Node
	// DescribeGroup optionally describes a live TV viewing unit reserved
	// with BeginChannel for other nodes' status pages.
	DescribeGroup func(group string) *core.PlaySession
	// Availability, when set (clustered nodes), is the node's view of
	// database reachability: resume records the database cannot take are
	// held and written later, and admission skips the cluster-wide check
	// while the database is down (failing open) instead of waiting on it.
	Availability *store.Availability
	// SeasonRevealer reuses cached episode evidence off the detail request path.
	SeasonRevealer func(core.RatingKey)
	// Vault holds already-stored NZBs and probed tracks (never triggers grabs).
	Vault vault.Store
	// OpenVaulted opens a vaulted Usenet release for low-priority header
	// probing without touching any indexer. Returns (nil, nil, nil) when absent.
	OpenVaulted func(ctx context.Context, rel core.Release) (core.MediaSource, []byte, error)
	// OpenCachedDebrid opens a debrid-cached or non-on-demand HTTP release for
	// low-priority header probing without touching any indexer or adding
	// uncached torrents. Returns (nil, nil) when not freely reachable.
	OpenCachedDebrid func(ctx context.Context, rel core.Release) (core.MediaSource, error)
	// DebridFileMeta returns already-fetched debrid file path and size from
	// memory without any database or API calls.
	DebridFileMeta func(rel core.Release) (path string, size int64, ok bool)
	// ExternalMediaInfo returns another server's probe of the file rel stands
	// for (RemuxDB), from memory. It fills only versions Ether has not
	// probed, and the facts stay Estimated.
	ExternalMediaInfo func(title *core.Title, rel core.Release, filePath string) (core.MediaInfo, bool)
	// ContentIDOf maps a release ID to its known W116 content ID in memory.
	ContentIDOf func(releaseID string) string
	// OnVersionProbed notifies listeners when probe facts are recorded for a release.
	OnVersionProbed func(key core.RatingKey, rel core.Release)
	// ResolveViewerLanguages applies the viewer's saved language rules to
	// the user passed to source ranking and probe validation.
	ResolveViewerLanguages func(context.Context, *core.User) *core.User
	// HeaderProbeBudget bounds bytes read per low-priority container header
	// probe (0 uses transcode.DefaultHeaderProbeBudget).
	HeaderProbeBudget int
	// Events receives playback domain events when non-nil.
	Events *events.Bus
	// EnrichEventContext optionally enriches PlaybackSessionContext with
	// app-level metadata (library, viewer tags, transcode HW, network locality).
	EnrichEventContext func(ps *core.PlaySession, title *core.Title, base events.PlaybackSessionContext) events.PlaybackSessionContext
	// CachedMarkers optionally supplies cached marker spans for a title/media
	// without performing network or blocking I/O.
	CachedMarkers func(key core.RatingKey, info core.MediaInfo) []MarkerSpan
}

// Options tune the manager. Zero values take the defaults noted.
type Options struct {
	// SessionSurface maps adapter identities to their session namespace.
	SessionSurface func(string) string
	// DataDir is where NZBs of resumable releases are kept (DataDir/playback/nzb).
	DataDir string
	// IdleTimeout ends sessions without viewer activity (default 2m).
	IdleTimeout time.Duration
	// PauseRetention bounds how long an explicitly paused session is kept
	// before expiring. Zero follows Server.PausedStreamMinutes (default 30m).
	PauseRetention time.Duration
	// StreamActivityTimeout is how long a session without active reads or
	// segment requests continues to count against stream limits and active
	// session listings (default 12s).
	StreamActivityTimeout time.Duration
	// WriteStallTimeout fails a direct-play write that makes no progress
	// for this long, so a client that stopped reading releases its source
	// (default IdleTimeout: a paused player is not cut off before its
	// session would be reaped anyway).
	WriteStallTimeout time.Duration
	// StoppedGrace ends a session this long after a "stopped" timeline (default 1m).
	StoppedGrace time.Duration
	// PrepareTimeout bounds resolve+open+probe (default 90s).
	PrepareTimeout time.Duration
	// AbandonedPrepareGrace keeps a Prepare running this long after its
	// last caller gave up (default 30s; negative cancels at once). A Plex
	// client that drops its decision request follows it with start.mpd,
	// start.m3u8 or a retry, which joins the same preparation instead of
	// inheriting its cancellation (#304). A compatible retry can retain a
	// completed source until its replacement finishes.
	AbandonedPrepareGrace time.Duration
	// ProbeTimeout bounds one Transcoder.Probe (default 30s).
	ProbeTimeout time.Duration
	// VerifyNativeProbe runs ffprobe in the background after every native
	// probe and logs disagreements (soak testing; off by default).
	VerifyNativeProbe bool
	// TracePlayback logs every loopback and direct-play range request and,
	// through the same ETHER_TRACE_PLAYBACK switch, Plex HLS/transcode requests.
	TracePlayback bool
	// FailoverTimeout bounds a background (loopback-triggered) failover (default 90s).
	FailoverTimeout time.Duration
	// ConnectionsPerStream derives the server-wide stream cap from the total
	// Usenet connections when Server.MaxStreams is 0 (default 8).
	ConnectionsPerStream int
	// MaxAttempts bounds how many releases one Prepare or failover tries.
	// Zero (the default) tries candidates until one plays, the candidate pool
	// is exhausted, or PrepareTimeout / FailoverTimeout / caller context expires.
	MaxAttempts int
	// MaxFailovers per session before giving up (default 6).
	MaxFailovers int
	// PayloadReplayGrace keeps a just-released source protected in memory so the
	// next open of the same payload does not commit a new ownership row. Zero
	// retires ownership before Open's finish returns.
	PayloadReplayGrace time.Duration
	// ChunkSize is the copy buffer size (default 1 MiB); ReadAhead the number
	// of chunks read ahead of the writer (default 4).
	ChunkSize int
	ReadAhead int
	// PinInterval is how often in-progress pins are reconciled (default 5m).
	PinInterval time.Duration
	// ResumeRetention drops resume records of titles no longer in progress
	// after this long (default 30 days).
	ResumeRetention time.Duration
	// IndexTimeout bounds the background container keyframe-index read
	// after a generation is published (default 60s). Play never waits on it.
	IndexTimeout time.Duration
	// SpeedCheckInterval is how often effective source-read delivery is compared
	// with media bitrate (default 2s). Speed checks during SpeedGrace after
	// a start, seek or failover are ignored (default 20s). Delivery staying
	// below SpeedThreshold (default 0.8) of its media bitrate for
	// SpeedSlowChecks consecutive checks (default 3) down-fails over, at
	// most MaxDownFailovers times (default 2; negative disables). A try
	// that finds no lower-bitrate release counts the same as a swap. When
	// the cap is reached, adaptation stops and the current source remains.
	// HLS replacements must copy video into the existing stream contract.
	SpeedCheckInterval time.Duration
	SpeedGrace         time.Duration
	SpeedThreshold     float64
	SpeedSlowChecks    int
	MaxDownFailovers   int
	// LoopbackAddr is the source server's listen address (default 127.0.0.1:0).
	LoopbackAddr string
	// SessionHeartbeat is how often a clustered node refreshes its shared
	// session rows (default 10s); SessionTTL is how long a row counts
	// without a refresh (default 45s).
	SessionHeartbeat time.Duration
	SessionTTL       time.Duration
	// Now is the clock (tests).
	Now func() time.Time
}

func (o *Options) defaults() {
	def := func(d *time.Duration, v time.Duration) {
		if *d <= 0 {
			*d = v
		}
	}
	def(&o.IdleTimeout, 2*time.Minute)
	def(&o.StreamActivityTimeout, 12*time.Second)
	def(&o.WriteStallTimeout, o.IdleTimeout)
	def(&o.StoppedGrace, time.Minute)
	def(&o.PrepareTimeout, 90*time.Second)
	if o.AbandonedPrepareGrace == 0 {
		o.AbandonedPrepareGrace = 30 * time.Second
	}
	def(&o.ProbeTimeout, 30*time.Second)
	def(&o.FailoverTimeout, 90*time.Second)
	def(&o.PinInterval, 5*time.Minute)
	def(&o.ResumeRetention, 30*24*time.Hour)
	def(&o.IndexTimeout, 60*time.Second)
	def(&o.SpeedCheckInterval, 2*time.Second)
	def(&o.SpeedGrace, 20*time.Second)
	if o.SpeedThreshold <= 0 {
		o.SpeedThreshold = 0.8
	}
	if o.SpeedSlowChecks <= 0 {
		o.SpeedSlowChecks = 3
	}
	if o.MaxDownFailovers == 0 {
		o.MaxDownFailovers = 2
	}
	def(&o.SessionHeartbeat, 10*time.Second)
	def(&o.SessionTTL, 45*time.Second)
	if o.ConnectionsPerStream <= 0 {
		o.ConnectionsPerStream = defaultConnectionsPerStream
	}
	if o.MaxFailovers <= 0 {
		o.MaxFailovers = 6
	}
	if o.ChunkSize <= 0 {
		o.ChunkSize = 1 << 20
	}
	if o.ReadAhead <= 0 {
		o.ReadAhead = 4
	}
	if o.LoopbackAddr == "" {
		o.LoopbackAddr = "127.0.0.1:0"
	}
	if o.Now == nil {
		o.Now = time.Now
	}
}

// Manager implements core.Playback.
type Manager struct {
	openFailures      map[core.RatingKey]map[string]bool
	subtitleScheduled map[string]bool
	subtitleRunning   bool
	channelWarmActive int
	sourceAccounting  sourceAccounting
	throughputMu      sync.Mutex
	throughputSamples []throughputSample
	// sourceCleanupBudget, when set, is the shutdown wait for in-flight
	// source cleanup. Production leaves it nil and uses
	// sourceCleanupShutdownWait. Tests install an already-expired context
	// so a blocked backend Close is detected by ordering, not by a timer
	// that can lose to a loaded machine.
	sourceCleanupBudget context.Context
	events              eventBus
	damageReports       damageReports
	deps                Deps
	opts                Options
	log                 *slog.Logger
	now                 func() time.Time
	resume              *resumeStore
	resumeSaveMu        sync.Mutex
	resumeSaves         int
	resumeSaveCond      *sync.Cond
	reg                 *registry // nil on a standalone server
	// titleInval broadcasts title invalidations (nil standalone).
	titleInval           *clusterbus.Invalidator
	bufs                 sync.Pool
	analysisBufs         sync.Pool
	swapLatency          swapLatencyWindow
	reserveConfigVersion atomic.Uint64
	remoteDelivery       atomic.Pointer[func(RemoteDeliveryEvent)]
	articlePrefix        atomic.Bool // config Usenet.ServeArticlePrefix

	cfgMu sync.RWMutex
	cfg   config.Config

	mu             sync.Mutex
	draining       bool // SetDraining: refuse new sessions
	closed         bool
	standbyActive  int
	reserveActive  int
	sessions       map[string]*session
	byIdent        map[identity]*session
	tokens         map[string]*generation
	encoderInputs  map[string]*encoderInputScope
	previewInputs  sync.Map // scoped extraction URLs, removed at process exit
	flights        map[flightKey]*flight
	pending        map[int64]int
	pendingN       int
	reservations   map[identity]struct{}
	usenetClaims   map[*session]struct{}
	channelGroups  map[identity]string
	externalGroups map[string]externalGroup
	lastCaps       map[int64]core.ClientCaps
	warm           map[identity]*warmEntry
	warmRequests   map[warmBudgetKey][]time.Time
	warmMisses     map[identity]time.Time // warm-ups that ended without a source (warmMissTTL)

	abandonedPrepares map[*flight]flightKey

	// onDemandWarmAt / onDemandWarmByAddon budget add-on streams opened
	// by warm-ups (onDemandWarmAdmit); lazily created under mu.
	onDemandWarmAt      map[int64]time.Time
	onDemandWarmByAddon map[string][]time.Time
	stalePrefers        map[stalePreferKey]stalePreference // picked releases that fell back (stalePreferTTL)
	audioFallbacks      map[audioFallbackKey]time.Time     // releases accepted as audio fallback after exhausting candidates (audioFallbackTTL)
	namesake            map[core.RatingKey]bool            // cached namesake lookups (namesake.go)
	probedRuntimes      map[core.RatingKey]time.Duration   // consensus probed runtimes overriding stale metadata (namesake.go)

	pinMu        sync.Mutex
	livePins     map[string]int
	progressPins map[string]bool
	pinsSwept    bool
	pinKick      chan struct{}

	// sharedMu guards one backend open per release payload. Distinct
	// sessions keep their own ids and stop independently.
	sharedMu sync.Mutex
	shared   map[string]*sharedHold

	releaseProbeMu      sync.RWMutex
	releaseProbes       map[string]core.MediaInfo
	releaseProbeKeys    map[string]string
	releaseProbesLoaded bool

	versionProbeMu     sync.Mutex
	versionProbeClosed bool
	versionProbes      map[core.RatingKey]*versionProbeState
	versionProbeCancel context.CancelFunc
	versionProbeSem    chan struct{}
	versionProbeWG     sync.WaitGroup

	srv     *http.Server
	baseURL string

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

var (
	_ core.Playback        = (*Manager)(nil)
	_ core.Prewarmer       = (*Manager)(nil)
	_ core.VariantPlayback = (*Manager)(nil)
	_ core.RemuxRequirer   = (*Manager)(nil)
)

// flightKey separates a plain Prepare from a PrepareVariant for a picked
// release: they must not share one resolution.
type flightKey struct {
	reuseID           string
	offerID           string
	offerAudio        string
	id                identity
	prefer            string
	exact             bool
	deferSupersession bool
	detail            bool
}

type warmBudgetKey struct {
	userID int64
	reason string
}

// activeFlightLocked returns an in-flight Prepare for id, if any.
func (m *Manager) activeFlightLocked(id identity) *flight {
	for k, f := range m.flights {
		match := k.id
		if !id.replacement {
			match.replacement = false
		}
		if match == id && !k.detail {
			return f
		}
	}
	return nil
}

// hasFlightLocked reports whether any Prepare for id is in flight.
func (m *Manager) hasFlightLocked(id identity) bool {
	return m.activeFlightLocked(id) != nil
}

// flight is one in-progress Prepare shared by concurrent callers.
type flight struct {
	sources   *sourceLifetime
	addonPlay *core.OnDemandPlay
	done      chan struct{}
	cancel    context.CancelFunc
	waiters   int
	detached  bool
	// playRequest: a play request (Prepare, or a bounded PrepareWithin
	// wait) joined, so the flight outlives its callers for a grace
	// (abandonFlightLocked). Surface plans and detail pages cancel at once.
	playRequest bool
	// playAt is when the first play request joined (experience start time).
	playAt time.Time
	// attemptAt and canceledAt track the shared flight's first real play
	// request and when its last caller left. They are guarded by Manager.mu.
	attemptAt  time.Time
	canceledAt time.Time
	title      *core.Title // set by the prepare worker
	// abandoned counts the times the last caller left; a grace timer
	// acts only if no caller joined since it was armed.
	abandoned       int
	abandonDeadline time.Time
	fallbackWaiters int
	sess            *session
	reused          *core.PlaySession // matched active source at admission
	failedSess      *session
	err             error
	// kind, when set, makes this flight open a non-catalogue plugin item
	// instead of resolving a catalogue title (spec §15.1).
	kind *core.KindInput
	// play marks the flight's work as a viewer's explicit Play
	// (core.ExplicitPlay) once a Play starts or joins it.
	play func()
}

// releaseLabel prefers the release name and falls back to the indexer.
func releaseLabel(r core.Release) string {
	if r.Name != "" {
		return r.Name
	}
	return r.Indexer
}

// attemptAllowed reports whether a zero-based candidate attempt is within
// Options.MaxAttempts (or unrestricted when MaxAttempts <= 0).
func (m *Manager) attemptAllowed(attempt int) bool {
	return m.opts.MaxAttempts <= 0 || attempt < m.opts.MaxAttempts
}

// cacheTitle is the display title stored with cache metadata.
func cacheTitle(t core.Title) string {
	if t.Type == core.TypeEpisode {
		return fmt.Sprintf("%s · S%02dE%02d · %s", t.ShowTitle, t.Season, t.Episode, t.Title)
	}
	return t.Title
}

// noteCause records a coarse cache reason when the cache supports provenance.
func (m *Manager) noteCause(releaseID, cause string) {
	if releaseID == "" {
		return
	}
	if rec, ok := m.deps.Cache.(core.CacheProvenanceRecorder); ok {
		rec.RecordProvenance(core.CacheProvenance{ReleaseID: releaseID, Cause: cause})
	}
}

// noteWarmCause records the source and reason a speculative open established.
func (m *Manager) noteWarmCause(res *core.Resolution, src core.MediaSource, reason, title string) {
	if res == nil || src == nil {
		return
	}
	var cause string
	switch reason {
	case core.PrewarmDetail:
		cause = core.CacheCauseDetailWarm
	case core.PrewarmTrailer:
		cause = core.CacheCauseTrailerWarm
	case core.PrewarmPostPlay:
		cause = core.CacheCausePostPlay
	case core.PrewarmBrowse:
		cause = core.CacheCauseBrowseWarm
	case core.PrewarmNextEpisode:
		cause = core.CacheCauseNextEpisode
	default:
		return
	}
	if rec, ok := m.deps.Cache.(core.CacheProvenanceRecorder); ok {
		rec.RecordProvenance(core.CacheProvenance{ReleaseID: res.Release.ID, RatingKey: res.Title, File: src.Name(), Size: src.Size(), Source: releaseLabel(res.Release), Indexer: res.Release.Indexer, Origin: sourceOrigin(src, res.Release), Title: title, Cause: cause})
	}
}

// Pin reasons used with core.SegmentCache.
const (
	PinReasonLive       = "playback:live"
	PinReasonInProgress = "playback:inprogress"
)

// New starts a Manager: the loopback source server and its background
// loops (idle expiry, pin reconciliation). Call Close to stop it.
func New(deps Deps, cfg config.Config, opts Options) (*Manager, error) {
	switch {
	case deps.Resolver == nil:
		return nil, errors.New("playback: Resolver is required")
	case deps.Engine == nil:
		return nil, errors.New("playback: Engine is required")
	case deps.Transcoder == nil:
		return nil, errors.New("playback: Transcoder is required")
	case deps.Catalog == nil:
		return nil, errors.New("playback: Catalog is required")
	case deps.SelectProfile == nil:
		return nil, errors.New("playback: SelectProfile is required")
	}
	opts.defaults()
	if deps.Logger == nil {
		deps.Logger = slog.Default()
	}
	if deps.HLSLookup == nil {
		tr := deps.Transcoder
		deps.HLSLookup = func(id string) (core.HLSSession, bool) { return tr.Session(id) }
	}
	m := &Manager{
		deps:     deps,
		opts:     opts,
		log:      deps.Logger.With("component", "playback"),
		now:      opts.Now,
		cfg:      cfg,
		sessions: map[string]*session{},
		byIdent:  map[identity]*session{},
		tokens:   map[string]*generation{},
		flights:  map[flightKey]*flight{},
		pending:  map[int64]int{},
		lastCaps: map[int64]core.ClientCaps{},
		warm:     map[identity]*warmEntry{}, warmRequests: map[warmBudgetKey][]time.Time{}, warmMisses: map[identity]time.Time{},
		livePins:         map[string]int{},
		progressPins:     map[string]bool{},
		pinKick:          make(chan struct{}, 1),
		releaseProbes:    map[string]core.MediaInfo{},
		releaseProbeKeys: map[string]string{},
		versionProbes:    map[core.RatingKey]*versionProbeState{},
		versionProbeSem:  make(chan struct{}, 1),
	}
	m.resumeSaveCond = sync.NewCond(&m.resumeSaveMu)
	m.articlePrefix.Store(cfg.Usenet.ServeArticlePrefix)
	chunk := opts.ChunkSize
	m.bufs.New = func() any { b := make([]byte, chunk); return &b }
	m.analysisBufs.New = func() any { b := make([]byte, 8<<20); return &b }
	if deps.DB != nil {
		if opts.DataDir == "" {
			return nil, errors.New("playback: DataDir is required with DB")
		}
		rs, err := newResumeStore(deps.DB, opts.DataDir)
		if err != nil {
			return nil, err
		}
		if deps.Availability != nil {
			rs.hold(deps.Availability, m.log)
		}
		m.resume = rs
		m.preloadReleaseProbes()
	}
	if deps.Cluster != nil {
		if deps.DB == nil {
			return nil, errors.New("playback: Cluster requires DB")
		}
		m.reg = newRegistry(m, deps.DB, deps.Cluster)
		m.startTitleInvalidation(deps.Cluster)
	}

	ln, err := net.Listen("tcp", opts.LoopbackAddr)
	if err != nil {
		if m.resume != nil {
			m.resume.close(context.Background())
		}
		m.titleInval.Close()
		return nil, fmt.Errorf("playback: loopback listen: %w", err)
	}
	m.baseURL = "http://" + ln.Addr().String()
	mux := http.NewServeMux()
	mux.HandleFunc("/src/{session}/{token}", m.serveLoopback)
	m.srv = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
		ErrorLog:          slog.NewLogLogger(m.log.Handler(), slog.LevelDebug),
	}
	m.ctx, m.cancel = context.WithCancel(context.Background())

	m.wg.Add(4)
	go func() {
		defer m.wg.Done()
		if err := m.srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			m.log.Error("loopback server stopped", "err", err)
		}
	}()
	go func() { defer m.wg.Done(); m.janitor() }()
	go func() { defer m.wg.Done(); m.pinLoop() }()
	go func() { defer m.wg.Done(); m.speedLoop() }()
	if m.reg != nil {
		m.reg.start()
	}
	m.log.Info("loopback source server listening", "addr", ln.Addr().String())
	return m, nil
}

// Close stops every session, the loopback server and background loops.
func (m *Manager) Close() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	m.cancel()
	ids := make([]string, 0, len(m.sessions))
	for id := range m.sessions {
		ids = append(ids, id)
	}
	flights := make([]*flight, 0, len(m.flights))
	for _, f := range m.flights {
		flights = append(flights, f)
	}
	m.mu.Unlock()
	for _, f := range flights {
		f.cancel()
	}
	for _, id := range ids {
		m.Stop(id)
	}
	m.cancel()
	m.closeVersionProbes()
	err := m.srv.Close()
	// Loops exit on cancellation. Source cleanup is a separate budget: it
	// must not be extended by pin reconcile, registry sync, or resume flush,
	// and it must not wait for a backend Close that is still blocked.
	m.wg.Wait()
	m.versionProbeWG.Wait()
	cleanupCtx, cleanupCancel := m.sourceCleanupContext()
	cleanupErr := m.drainSourceCleanup(cleanupCtx)
	// Canceling the budget makes Err return Canceled even when the deadline
	// has not fired. An expired budget is the error from before that cancel.
	expired := cleanupCtx.Err()
	cleanupCancel()
	if cleanupErr != nil {
		err = errors.Join(err, fmt.Errorf("playback: source cleanup unfinished: %w", cleanupErr))
	}
	// A background fill can drop its generation ref, and therefore enter
	// Close, after the retirement goroutine has already released the cleanup
	// counter. An expired budget still has to report that blocked Close.
	// A live budget lets the fast drop finish before ownership is judged.
	if expired == nil {
		m.waitUntilSourcesSettled(sourceCleanupShutdownWait)
	} else if !m.sourcesSettled() && !errors.Is(err, expired) {
		err = errors.Join(err, fmt.Errorf("playback: source cleanup unfinished: %w", expired))
	}
	if m.reg != nil {
		m.reg.close()
	}
	m.titleInval.Close()
	m.waitResumeSaves()
	if m.resume != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		if herr := m.resume.close(ctx); herr != nil {
			m.log.Warn("playback: resume records lost at shutdown", "err", herr)
			err = errors.Join(err, herr)
		}
		cancel()
	}
	m.sourceAccounting.mu.Lock()
	pending := m.sourceAccounting.owners
	m.sourceAccounting.mu.Unlock()
	if pending != 0 {
		err = errors.Join(err, fmt.Errorf("playback: %d source responsibilities remain protected", pending))
	}
	return err
}

// waitUntilSourcesSettled polls until payload ownership and source
// responsibilities have drained, or d elapses. A blocked backend Close still
// reports as protected after the budget; a close that already left the wait
// group is not reported as lost.
func (m *Manager) waitUntilSourcesSettled(d time.Duration) {
	deadline := time.Now().Add(d)
	for {
		if m.sourcesSettled() || !time.Now().Before(deadline) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (m *Manager) sourcesSettled() bool {
	m.sourceAccounting.mu.Lock()
	owners := m.sourceAccounting.owners
	m.sourceAccounting.mu.Unlock()
	if owners != 0 {
		return false
	}
	return m.resume == nil || m.resume.payload.pendingError() == nil
}

// SetDraining stops (true) or resumes (false) admitting new playback
// sessions on this node. A draining node — about to restart for an update
// — keeps serving its existing sessions and their seeks, but a new Prepare
// or live TV tune fails with core.ErrStreamLimit so the client retries,
// reaching another node through another published connection.
func (m *Manager) SetDraining(draining bool) {
	m.mu.Lock()
	changed := m.draining != draining
	m.draining = draining
	m.mu.Unlock()
	if changed {
		if draining {
			m.log.Info("playback: draining: no new sessions on this node")
		} else {
			m.log.Info("playback: no longer draining")
		}
	}
}

// Draining reports whether SetDraining(true) is in effect.
func (m *Manager) Draining() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.draining
}

// ResumeOutboxStatus reports resume records held through a database
// outage; ok is false when records are written synchronously.
func (m *Manager) ResumeOutboxStatus() (st store.OutboxStatus, ok bool) {
	m.waitResumeSaves()
	if m.resume == nil || m.resume.held == nil {
		return st, false
	}
	return m.resume.held.Status(), true
}

func (m *Manager) beginResumeSave() {
	m.resumeSaveMu.Lock()
	m.resumeSaves++
	m.resumeSaveMu.Unlock()
}

func (m *Manager) endResumeSave() {
	m.resumeSaveMu.Lock()
	m.resumeSaves--
	if m.resumeSaves == 0 && m.resumeSaveCond != nil {
		m.resumeSaveCond.Broadcast()
	}
	m.resumeSaveMu.Unlock()
}

func (m *Manager) waitResumeSaves() {
	if m.resumeSaveCond == nil {
		return
	}
	m.resumeSaveMu.Lock()
	for m.resumeSaves > 0 {
		m.resumeSaveCond.Wait()
	}
	m.resumeSaveMu.Unlock()
}

// errDraining is returned for new sessions while the node drains.
var errDraining = fmt.Errorf("%w: this server is restarting for an update; try again", core.ErrStreamLimit)

// SetConfig applies a new config snapshot (stream limits).
func (m *Manager) SetConfig(cfg config.Config) {
	m.cfgMu.Lock()
	previousReadAhead := m.cfg.Cache.PlaybackReadAhead()
	previousDebridReadAhead := m.cfg.Debrid.ReadAheadChunks
	previousDebridChunk := m.cfg.Debrid.ChunkBytes
	m.cfg = cfg
	m.articlePrefix.Store(cfg.Usenet.ServeArticlePrefix)
	m.reserveConfigVersion.Add(1)
	m.cfgMu.Unlock()
	m.mu.Lock()
	m.warm = map[identity]*warmEntry{}
	var sessions []*session
	if cfg.Cache.Mode == "off" || cfg.Cache.PlaybackReadAhead() < previousReadAhead || cfg.Debrid.ReadAheadChunks != previousDebridReadAhead || cfg.Debrid.ChunkBytes != previousDebridChunk {
		for _, s := range m.sessions {
			sessions = append(sessions, s)
		}
	}
	m.mu.Unlock()
	for _, s := range sessions {
		s.reserve.stop()
	}
}

func (m *Manager) config() config.Config {
	m.cfgMu.RLock()
	defer m.cfgMu.RUnlock()
	return m.cfg
}

// UserStreamLimit is the number of concurrent streams a user may hold: the
// user's own limit, else the server default; 0 means unlimited.
func UserStreamLimit(cfg config.Config, u *core.User) int {
	switch {
	case u != nil && u.StreamLimit > 0:
		return u.StreamLimit
	case u != nil && u.StreamLimit < 0:
		return 0
	case cfg.Server.DefaultStreamLimit > 0:
		return cfg.Server.DefaultStreamLimit
	}
	return 0
}

// Article fetches borrow shared pool connections. Eight is a planning
// estimate for parallel reads, not a minimum number of sockets per stream.
const defaultConnectionsPerStream = 8

// PrimaryUsenetConnections is the configured capacity available for normal playback.
func PrimaryUsenetConnections(cfg config.Config) int {
	total := 0
	for _, p := range cfg.Usenet.Providers {
		if p.Enabled && !p.Backfill && p.Connections > 0 {
			total += p.Connections
		}
	}
	return total
}

// ServerStreamLimit returns the explicit cap or the Usenet-only estimate,
// rounded up so a partial group still gets a stream. Zero means unlimited.
func ServerStreamLimit(cfg config.Config, connsPerStream int) int {
	if cfg.Server.MaxStreams > 0 {
		return cfg.Server.MaxStreams
	}
	if connsPerStream <= 0 {
		connsPerStream = defaultConnectionsPerStream
	}
	total := PrimaryUsenetConnections(cfg)
	limit := total / connsPerStream
	if total%connsPerStream != 0 {
		limit++
	}
	return limit
}

// reserve claims a stream slot for a Prepare, enforcing per-user and
// server-wide limits. Sessions of the same user and client generally count as
// replaceable. WebDAV counts each file separately. A clustered node then
// checks the same limits against the whole cluster (see registry.admit).
func (m *Manager) reserve(ctx context.Context, user *core.User, caps core.ClientCaps, id identity) error {
	cfg := m.config()
	userLimit := UserStreamLimit(cfg, user)
	serverLimit := cfg.Server.MaxStreams
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return errors.New("playback: shutting down")
	}
	if m.draining {
		m.mu.Unlock()
		return errDraining
	}
	userN, total, children := m.reservationCountsLocked(id)
	group := m.channelGroups[id]
	if strings.HasPrefix(group, "broadcast-") {
		userLimit = 0
	} // Viewer admission already reserved this output.
	if group != "" && children >= 3 {
		m.mu.Unlock()
		return fmt.Errorf("%w: channel source overlap limit", core.ErrStreamLimit)
	}
	if userLimit > 0 && userN >= userLimit {
		m.mu.Unlock()
		m.emitConcurrencyExceeded(user, caps, id.key, userLimit, userN)
		return fmt.Errorf("%w: %s is using %d of %d streams", core.ErrStreamLimit, userLabel(user), userN, userLimit)
	}
	if serverLimit > 0 && total >= serverLimit {
		m.mu.Unlock()
		m.emitConcurrencyExceeded(user, caps, id.key, serverLimit, total)
		return &core.ServerStreamLimitError{Limit: serverLimit}
	}
	if m.reservations == nil {
		m.reservations = map[identity]struct{}{}
	}
	m.reservations[id] = struct{}{}
	m.pending[user.ID]++
	m.pendingN++
	m.mu.Unlock()
	// Yield any background version header probes immediately so playback
	// preparation never competes for connections or I/O.
	m.cancelVersionProbes()
	if m.reg == nil {
		return nil
	}
	// A source joining this node's own channel group adds no unit.
	if group != "" && children > 0 {
		m.reg.poke()
		return nil
	}
	claim := unitRow{id: pendingID(m.reg.self, id), user: id.userID, client: clusterClientID(id), grp: group, kind: unitPending}
	if err := m.reg.admit(ctx, user, id, claim, userN, total, userLimit, serverLimit); err != nil {
		m.mu.Lock()
		m.unreserveLocked(id)
		m.mu.Unlock()
		m.reg.poke()
		if errors.Is(err, core.ErrStreamLimit) {
			lim, active := userLimit, userN
			if lim <= 0 {
				lim, active = serverLimit, total
			}
			m.emitConcurrencyExceeded(user, caps, id.key, lim, active)
		}
		return err
	}
	return nil
}

func (m *Manager) unreserveLocked(id identity) {
	userID := id.userID
	delete(m.reservations, id)
	if m.pending[userID]--; m.pending[userID] <= 0 {
		delete(m.pending, userID)
	}
	m.pendingN--
}

func userLabel(u *core.User) string {
	if u.Username != "" {
		return u.Username
	}
	if u.Title != "" {
		return u.Title
	}
	return fmt.Sprintf("user %d", u.ID)
}

func (m *Manager) prepareIdentity(userID int64, key core.RatingKey, caps core.ClientCaps, prefer string, exact, deferSupersession bool) identity {
	id := identity{userID: userID, clientID: caps.ClientID, key: key, surface: m.playbackSurface(string(caps.Protocol)), staticRead: caps.StaticRead}
	if deferSupersession && (exact || !isAutoVersionSelector(prefer)) {
		id.variant, id.exact = prefer, exact
	}
	return id
}

// Prepare resolves and opens a source for the user and client, enforcing
// stream limits, or returns the existing session for the same user, client
// and title. Concurrent calls for the same session share one resolution.
func (m *Manager) Prepare(ctx context.Context, user *core.User, key core.RatingKey, caps core.ClientCaps) (*core.PlaySession, error) {
	return m.prepareEntry(ctx, user, key, caps, "", false, false)
}

// PrepareSurface keeps a prepared source until its owning session opens or expires.
func (m *Manager) PrepareSurface(ctx context.Context, user *core.User, key core.RatingKey, caps core.ClientCaps, releaseID string, exact bool) (*core.PlaySession, error) {
	if exact && releaseID == "" {
		return nil, core.ErrNotAvailable
	}
	return m.prepareEntry(ctx, user, key, caps, releaseID, exact, true)
}

// prepareEntry is Prepare plus an optional picked release (prefer != "").
// An existing session on a different release is replaced, never reused.
func (m *Manager) prepareEntry(ctx context.Context, user *core.User, key core.RatingKey, caps core.ClientCaps, prefer string, exact, deferSupersession bool) (*core.PlaySession, error) {
	ps, _, err := m.prepareOwnedEntry(ctx, user, key, caps, prefer, exact, deferSupersession)
	return ps, err
}

func (m *Manager) prepareOwnedEntry(ctx context.Context, user *core.User, key core.RatingKey, caps core.ClientCaps, prefer string, exact, deferSupersession bool) (*core.PlaySession, core.SourceRetirement, error) {
	return m.prepareOwnedWithin(ctx, 0, user, key, caps, prefer, exact, deferSupersession, false, "")
}

// PrepareWithin leaves a timed-out flight running for a subsequent retry.
// A non-positive wait joins until completion or client cancellation; the shared
// flight remains bounded by PrepareTimeout. This is still an explicit Play.
// The prepared source does not supersede the client's current session.
func (m *Manager) PrepareWithin(ctx context.Context, wait time.Duration, user *core.User, key core.RatingKey, caps core.ClientCaps, release string, exact bool) (*core.PlaySession, error) {
	if exact && release == "" {
		return nil, core.ErrNotAvailable
	}
	ps, _, err := m.prepareOwnedWithin(ctx, wait, user, key, caps, release, exact, true, true, "")
	return ps, err
}

// PrepareVersionSwitch uses regular source admission, retaining the active
// playback session if the admitted file has the same revision.
func (m *Manager) PrepareVersionSwitch(ctx context.Context, wait time.Duration, user *core.User, key core.RatingKey, caps core.ClientCaps, release string, exact bool, active string) (*core.PlaySession, error) {
	if exact && release == "" {
		return nil, core.ErrNotAvailable
	}
	ps, _, err := m.prepareOwnedWithin(ctx, wait, user, key, caps, release, exact, true, true, active)
	return ps, err
}

func (m *Manager) prepareOwnedWithin(ctx context.Context, wait time.Duration, user *core.User, key core.RatingKey, caps core.ClientCaps, prefer string, exact, deferSupersession, playRequested bool, reuseID string) (prepared *core.PlaySession, retired core.SourceRetirement, prepareErr error) {
	prepareStarted := time.Now()
	if user == nil {
		return nil, nil, core.ErrUnauthorized
	}
	if lookup, ok := m.deps.Catalog.(core.StoredTitleLookup); ok {
		if title, err := lookup.StoredTitle(ctx, key); err == nil && title != nil && title.IsFutureRelease(m.now()) {
			return nil, nil, fmt.Errorf("playback: title releases on %s: %w", title.Released.Format("2006-01-02"), core.ErrUnreleased)
		}
	}
	if prefer != "" && !exact && m.titleReleaseRejected(ctx, key, core.Release{ID: prefer}) {
		prefer = ""
	}
	id := m.prepareIdentity(user.ID, key, caps, prefer, exact, deferSupersession)
	id.discNavigation = core.DiscNavigation(ctx)
	id.automaticVersion = exact && core.AutomaticVersion(ctx)
	picked := prefer
	offer := core.PlaybackVersionOfferDetails(ctx, prefer)
	offerID := offer.Release.ID
	arrived, play := m.now(), !deferSupersession || playRequested
	recordRefusal := play || core.ExplicitPlay(ctx) || core.IsPlaybackDelivery(ctx)
	for {
		id.replacement = false
		m.mu.Lock()
		if m.closed {
			m.mu.Unlock()
			return nil, nil, errors.New("playback: shutting down")
		}
		var promotedReplaced []string
		if !deferSupersession && picked != "" {
			variantID := identity{userID: user.ID, clientID: caps.ClientID, key: key, surface: id.surface, variant: picked, exact: exact, automaticVersion: id.automaticVersion}
			if prep := m.byIdent[variantID]; prep != nil {
				stale := !exact && m.preferenceStaleLocked(key, picked, m.now())
				if m.sessionFitsSelection(prep, caps, "", exact) && (m.sessionFitsSelection(prep, caps, picked, exact) || (stale && prep.prefer == picked)) {
					promotedReplaced = m.promotePreparedLocked(id, variantID, prep, caps.Protocol != "plex")
				}
			}
		}
		if prefer != "" && !exact && m.preferenceStaleLocked(key, prefer, m.now()) {
			entry := m.stalePrefers[stalePreferKey{key, prefer}]
			latchedPick := prefer
			retry := stalePreferTTL - m.now().Sub(entry.at)
			// Record after admission, outside m.mu, including when Auto reused
			// an existing session and never called Resolve.
			defer func() {
				entry.played = ""
				if prepared != nil && prepared.Resolution != nil {
					entry.played = prepared.Resolution.Release.ID
				}
				if prepareErr != nil {
					entry.reason += "; automatic preparation: " + prepareErr.Error()
				}
				m.recordPreferenceFallback(ctx, key, latchedPick, entry, retry, true)
			}()
			// The picked version fell back moments ago: this open is the
			// automatic choice (stale_prefer.go).
			prefer = ""
			if deferSupersession {
				id.variant = ""
			}
		}
		m.lastCaps[user.ID] = caps
		s := m.byIdent[id]
		if id.variant == "" && !id.exact && !id.discNavigation && id.clientID != "" && m.channelGroups[id] == "" &&
			isAutoVersionSelector(prefer) && !m.sessionFitsSelection(s, caps, prefer, exact) {
			staged := id
			staged.replacement = true
			candidate := m.byIdent[staged]
			stage := candidate != nil || m.hasFlightLocked(staged)
			if s != nil {
				s.mu.Lock()
				stage = stage || !s.preparedOnly
				s.mu.Unlock()
			}
			if deferSupersession && stage {
				// An Auto re-decision can reject the current source on a tighter
				// cap. Keep that source addressable until the replacement is
				// admitted, including when the new search fails or is canceled.
				id, s = staged, candidate
			} else if !deferSupersession && m.sessionFitsSelection(candidate, caps, prefer, exact) {
				promotedReplaced = append(promotedReplaced, m.promotePreparedLocked(id, staged, candidate, caps.Protocol != "plex")...)
				s = candidate
			}
		}
		if s == nil && deferSupersession && !isAutoVersionSelector(prefer) && !exact {
			autoID := id
			autoID.variant = ""
			if def := m.byIdent[autoID]; m.sessionFitsSelection(def, caps, prefer, false) {
				s = def
			}
		}
		if s != nil {
			if m.sessionFitsSelection(s, caps, prefer, exact) &&
				(offerID == "" || (s.offer.Release.ID == offerID && s.offer.AudioLanguage == offer.AudioLanguage)) {
				s.setNoVideoTranscode(caps.NoVideoTranscode)
				now := m.now()
				if !m.sessionCountsForLimit(s, now) {
					cfg := m.config()
					userLimit := UserStreamLimit(cfg, user)
					serverLimit := cfg.Server.MaxStreams
					userN, total, _ := m.reservationCountsLocked(id)
					if serverLimit == 0 && s.current().usesUsenet() {
						serverLimit = ServerStreamLimit(cfg, m.opts.ConnectionsPerStream)
						total = m.usenetCountLocked(id)
					}
					if userLimit > 0 && userN >= userLimit {
						m.mu.Unlock()
						m.stopReplaced(promotedReplaced)
						m.emitConcurrencyExceeded(user, caps, key, userLimit, userN)
						err := fmt.Errorf("%w: %s is using %d of %d streams", core.ErrStreamLimit, userLabel(user), userN, userLimit)
						if recordRefusal {
							m.noteStreamRefusal(ctx, user, key, s.title, caps, arrived, err)
						}
						return nil, nil, err
					}
					if serverLimit > 0 && total >= serverLimit {
						m.mu.Unlock()
						m.stopReplaced(promotedReplaced)
						m.emitConcurrencyExceeded(user, caps, key, serverLimit, total)
						err := &core.ServerStreamLimitError{Limit: serverLimit}
						if recordRefusal {
							m.noteStreamRefusal(ctx, user, key, s.title, caps, arrived, err)
						}
						return nil, nil, err
					}
				}
				if !deferSupersession {
					promotedReplaced = append(promotedReplaced, m.promotePreparedLocked(id, id, s, caps.Protocol != "plex")...)
				}
				if play && s.id != reuseID {
					s.mu.Lock()
					if s.viewerState == "paused" || s.viewerState == "stopped" || !s.stopAt.IsZero() || s.stoppedBySurface {
						// This is a new play, not another step in the old
						// recovery chain. Proven permanent failures remain
						// in openFailures and the resolver's bad-source store.
						s.invalidateDirectRetryLocked()
						s.resetTriedForNewPlayLocked()
						if s.viewerState != "paused" || s.stoppedBySurface {
							s.addonPlay.Cancel()
							s.addonPlay = &core.OnDemandPlay{}
						}
						s.setViewerStateLocked("", now)
						s.failovers, s.downFailovers, s.stallContinues = 0, 0, 0
						if s.cur != nil {
							s.alternates = s.cur.res.Alternates
						}
					}
					s.mu.Unlock()
				}
				s.claimed = true
				if c := core.ClientQualityCapFrom(ctx); c.Set() {
					s.mu.Lock()
					s.clientCap = c
					s.mu.Unlock()
				}
				m.mu.Unlock()
				m.stopReplaced(promotedReplaced)
				s.touch(now)
				if play && s.id != reuseID {
					s.mu.Lock()
					s.exp.noteRequest(arrived)
					s.mu.Unlock()
				}
				m.reg.poke()
				return m.snapshotForAdmission(ctx, s, caps, prepareStarted, wait)
			}
			old := s.id
			m.mu.Unlock()
			m.stopReplaced(promotedReplaced)
			m.log.Debug("source selection changed; replacing session", "session", old, "prefer", prefer)
			m.recordTimelineByID(old, TimelineEvent{
				Kind:    "quality",
				Level:   "info",
				Message: "Switching playback quality or version",
				Detail:  timelineStartDetail(caps, prefer),
			})
			m.Stop(old)
			continue
		}
		break
	}
	// A chapter read can open an existing source but cannot trial-add one.
	// Play must be able to resolve independently if the read found nothing.
	detail := core.IndexerPurpose(ctx) == core.IndexerPurposeDetail
	fk := flightKey{id: id, reuseID: reuseID, prefer: prefer, exact: exact, deferSupersession: deferSupersession, detail: detail, offerID: offerID, offerAudio: offer.AudioLanguage}
	f := m.flights[fk]
	if f == nil && !deferSupersession {
		// Join the bounded decision wait (PrepareWithin) already preparing
		// this selection rather than resolving and opening a second source.
		alt := fk
		alt.deferSupersession = true
		alt.id = m.prepareIdentity(user.ID, key, caps, prefer, exact, true)
		alt.id.discNavigation = id.discNavigation
		if f = m.flights[alt]; f != nil {
			fk = alt
		}
	}
	if f == nil && picked != prefer {
		// The open that found the pick stale is still preparing the
		// automatic choice under the pick's flight: join it.
		alt := fk
		alt.prefer = picked
		if deferSupersession {
			alt.id.variant = picked
		}
		if f = m.flights[alt]; f != nil {
			fk = alt
		} else if !deferSupersession {
			alt.deferSupersession = true
			alt.id.variant, alt.id.exact = picked, exact
			if f = m.flights[alt]; f != nil {
				fk = alt
			}
		}
	}
	if f == nil {
		parent := context.WithoutCancel(ctx)
		if detail || core.IsBackgroundAnalysis(ctx) || caps.BroadcastBitrateKbps > 0 {
			parent = ctx
		}
		wctx, cancel := context.WithTimeout(parent, m.opts.PrepareTimeout)
		wctx, play := core.WithExplicitPlayLatch(wctx)
		f = &flight{addonPlay: &core.OnDemandPlay{}, sources: newSourceLifetime(user.ID, string(caps.Protocol), caps.ClientID), done: make(chan struct{}), cancel: cancel, play: play}
		m.flights[fk] = f
		u := *user
		go m.runFlight(wctx, f, fk, &u, caps)
	}
	if f.play != nil && core.ExplicitPlay(ctx) {
		f.play()
	}
	var prior *flight
	if play && caps.Protocol == "plex" && caps.ClientID != "" && !detail {
		prior = m.holdAbandonedPrepareLocked(id, f, caps, prefer, exact)
		if prior != nil {
			defer m.releaseAbandonedPrepare(prior)
		}
	}
	f.waiters++
	f.playRequest = f.playRequest || play
	if play && f.playAt.IsZero() {
		f.playAt = arrived
	}
	f.noteAttempt(ctx, caps, play || core.ExplicitPlay(ctx) || core.IsPlaybackDelivery(ctx), arrived)
	m.mu.Unlock()
	var timeout <-chan time.Time
	if wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		timeout = timer.C
	}

	select {
	case <-f.done:
		if f.err != nil {
			if prior != nil && canReuseAfterPrepareFailure(f.err) &&
				m.claimAbandonedPrepare(ctx, prior, id, user, caps, prefer, exact, deferSupersession, arrived) {
				return m.snapshotForAdmission(ctx, prior.sess, caps, prepareStarted, wait)
			}
			return nil, f.sources, f.err
		}
		if f.reused != nil {
			return f.reused, nil, ctx.Err()
		}
		if !deferSupersession && f.sess != nil {
			m.mu.Lock()
			replaced := m.promotePreparedLocked(id, f.sess.ident, f.sess, caps.Protocol != "plex")
			f.sess.claimed = true
			m.mu.Unlock()
			m.stopReplaced(replaced)
			m.reg.poke()
		}
		if play {
			f.sess.mu.Lock()
			f.sess.exp.noteRequest(arrived)
			f.sess.mu.Unlock()
		}
		return m.snapshotForAdmission(ctx, f.sess, caps, prepareStarted, wait)
	case <-ctx.Done():
		m.mu.Lock()
		f.waiters--
		if f.waiters == 0 {
			f.addonPlay.Cancel()
		}
		if f.waiters == 0 && !f.detached {
			f.noteCancellation(ctx.Err(), m.now())
			if caps.BroadcastBitrateKbps > 0 {
				m.cancelFlightLocked(fk, f)
			} else {
				m.abandonFlightLocked(fk, f)
			}
		}
		m.mu.Unlock()
		return nil, f.sources, ctx.Err()
	case <-timeout:
		m.mu.Lock()
		f.waiters--
		f.detached = true
		m.mu.Unlock()
		return nil, f.sources, core.ErrPrepareSlow
	}
}

// abandonFlightLocked handles a flight whose last caller gave up. One
// play request's cancellation must not decide for the next: the flight
// keeps running for AbandonedPrepareGrace so a following start or retry
// joins it. Only then, still unwanted, is it cancelled, or its prepared session
// released. A cancelled flight leaves m.flights at once, so a later
// caller starts a new one instead of inheriting context.Canceled.
func (m *Manager) abandonFlightLocked(fk flightKey, f *flight) {
	if !f.playRequest || m.opts.AbandonedPrepareGrace < 0 {
		m.cancelFlightLocked(fk, f)
		return
	}
	f.abandoned++
	gen := f.abandoned
	f.abandonDeadline = time.Now().Add(m.opts.AbandonedPrepareGrace)
	if fk.deferSupersession && f.kind == nil && fk.id.surface == m.playbackSurface("plex") {
		if m.abandonedPrepares == nil {
			m.abandonedPrepares = make(map[*flight]flightKey)
		}
		m.abandonedPrepares[f] = fk
	}
	time.AfterFunc(m.opts.AbandonedPrepareGrace, func() { m.expireAbandonedFlight(fk, f, gen) })
}

func (m *Manager) cancelFlightLocked(fk flightKey, f *flight) {
	if m.flights[fk] == f {
		delete(m.flights, fk)
	}
	f.cancel()
}

func (m *Manager) expireAbandonedFlight(fk flightKey, f *flight, gen int) {
	m.mu.Lock()
	if f.abandoned != gen || f.fallbackWaiters > 0 {
		m.mu.Unlock()
		return
	}
	delete(m.abandonedPrepares, f)
	if f.waiters > 0 || f.detached {
		m.mu.Unlock()
		return
	}
	select {
	case <-f.done:
	default:
		m.cancelFlightLocked(fk, f)
		m.mu.Unlock()
		return
	}
	s := f.sess
	if s == nil || s.claimed || m.sessions[s.id] != s {
		m.mu.Unlock()
		return
	}
	g := m.detachSessionLocked(s)
	m.mu.Unlock()
	m.log.Debug("abandoned preparation was not claimed; releasing it", "session", s.id, "key", fk.id.key)
	m.finishSessionStop(s, g)
}

func (m *Manager) runFlight(ctx context.Context, f *flight, fk flightKey, user *core.User, caps core.ClientCaps) {
	defer func() {
		if r := recover(); r != nil {
			m.mu.Lock()
			if m.flights[fk] == f {
				delete(m.flights, fk)
			}
			if m.byIdent[fk.id] == nil {
				delete(m.channelGroups, fk.id)
			}
			m.mu.Unlock()
			f.sess = nil
			f.err = fmt.Errorf("playback: prepare panic: %v", r)
			f.sources.seal()
		}
		f.cancel()
		close(f.done)
	}()
	s, err := m.prepare(ctx, fk.id, user, caps, fk.prefer, fk.exact, fk.deferSupersession, f.kind, f, fk.reuseID)
	m.mu.Lock()
	if m.flights[fk] == f {
		delete(m.flights, fk)
	}
	if err != nil && m.byIdent[fk.id] == nil {
		delete(m.channelGroups, fk.id)
	}
	playAt, attemptAt, canceledAt := f.playAt, f.attemptAt, f.canceledAt
	m.mu.Unlock()
	if s != nil && !playAt.IsZero() {
		s.mu.Lock()
		s.exp.noteRequest(playAt)
		s.mu.Unlock()
	}
	f.sess, f.err = s, err
	if err != nil {
		f.sources.seal()
		if s == nil && f.failedSess == nil && errors.Is(err, core.ErrStreamLimit) {
			title := f.title
			if f.kind != nil {
				title = f.kind.Title
			}
			m.noteStreamRefusal(ctx, user, fk.id.key, title, caps, attemptAt, err)
			return
		}
		if s == nil && !canceledAt.IsZero() {
			m.notePlaybackAttempt(user, fk.id.key, f.title, caps, attemptAt, canceledAt, context.Canceled)
			return
		}
		errSess := s
		if errSess == nil && f.failedSess != nil && !attemptAt.IsZero() && !errors.Is(err, context.Canceled) && !errors.Is(err, core.ErrPrepareSlow) && !errors.Is(err, core.ErrPreparing) && !errors.Is(err, core.ErrDownloadQueued) && !errors.Is(err, core.ErrJobsBusy) {
			errSess = f.failedSess
			errSess.mu.Lock()
			errSess.preparedOnly = false
			errSess.exp.noteRequest(attemptAt)
			errSess.exp.failure = OwnerError(err)
			errSess.mu.Unlock()
		}
		m.emitEvent("error", errSess, err)
	}
}

func (m *Manager) prepare(ctx context.Context, id identity, user *core.User, caps core.ClientCaps, prefer string, exact, deferSupersession bool, kind *core.KindInput, f *flight, reuseID string) (*session, error) {
	sources := f.sources
	log := m.log.With("user", userLabel(user), "client", caps.ClientID, "key", id.key)
	if err := m.reserve(ctx, user, caps, id); err != nil {
		log.Info("stream limit", "err", err)
		return nil, err
	}
	registered := false
	defer func() {
		if !registered {
			m.mu.Lock()
			m.unreserveLocked(id)
			m.mu.Unlock()
			m.reg.poke()
		}
	}()

	var title *core.Title
	if kind != nil {
		// A plugin kind item is not in the catalogue: its projected Title
		// travels with the input.
		title = kind.Title
		if title == nil || title.Key != id.key {
			return nil, core.ErrNotFound
		}
	} else {
		var err error
		title, err = m.deps.Catalog.Get(ctx, id.key)
		if err != nil {
			return nil, fmt.Errorf("playback: title %s: %w", id.key, err)
		}
	}
	if title == nil || title.IsFutureRelease(m.now()) {
		return nil, fmt.Errorf("playback: title is not released: %w", core.ErrUnreleased)
	}
	if title.Type == core.TypeShow || title.Type == core.TypeSeason {
		return nil, fmt.Errorf("playback: %s is a %s, not a playable item: %w", id.key, title.Type, core.ErrNotFound)
	}
	f.title = title
	profile := m.selectProfile(caps, user, title.Key)
	s := newSession(randomID(16), id, user, caps, title, profileKey(profile), m.now())
	s.qualityOrder = profile.QualityOrder
	if f.addonPlay != nil {
		s.addonPlay = f.addonPlay
	}
	s.timelineEnabled = !core.IsBackgroundAnalysis(ctx)
	log = log.With("session", s.id)
	if kind != nil {
		s.kindOpen = kind.Open
		s.kindOpenCandidate = kind.OpenCandidate
		s.kindSourceID = kind.SourceID
	}
	s.sources = sources
	defer func() {
		if !registered {
			sources.seal()
		}
	}()
	s.preparedOnly = deferSupersession
	s.prefer = prefer
	s.clientCap = core.ClientQualityCapFrom(ctx)
	s.offer = core.PlaybackVersionOfferDetails(ctx, prefer)
	s.exact = exact
	s.resetSpeed(m.now(), m.opts.SpeedGrace)
	m.mu.Lock()
	s.playbackGroup = m.channelGroups[id]
	m.mu.Unlock()
	m.recordTimeline(s, TimelineEvent{
		At:      s.startedAt,
		Kind:    "started",
		Level:   "info",
		Message: "Playback requested",
		Detail:  timelineStartDetail(caps, prefer),
	})

	openStart := time.Now()
	var g *generation
	var err error
	if kind != nil {
		g, err = m.openKindInitial(ctx, s)
	} else {
		g, err = m.openInitial(ctx, s, profile)
	}
	if os.Getenv("ETHER_TRACE_PLAYBACK") != "" {
		var relID string
		var dur time.Duration
		if g != nil {
			relID = g.releaseID()
			dur = g.infoSnapshot().Duration
		}
		log.Info("playback trace: prepare.openInitial",
			"prefer", prefer,
			"exact", exact,
			"release", relID,
			"duration_s", int(dur.Seconds()),
			"open_ms", time.Since(openStart).Milliseconds(),
			"err", err,
		)
	}
	if err != nil {
		s.mu.Lock()
		s.closed = true
		s.mu.Unlock()
		f.failedSess = s
		log.Info("prepare failed", "err", err)
		return nil, err
	}
	if reuseID != "" {
		if active := m.matchVersionSwitchSource(s, g, reuseID); active != nil {
			f.reused = active
			m.dropGeneration(g)
			return nil, nil
		}
	}

	releaseClaim, err := m.claimUsenetStream(ctx, s, g)
	if err != nil {
		m.dropGeneration(g)
		return nil, err
	}
	defer releaseClaim()

	s.adopt(g)
	// Pin before the session becomes visible: a Stop racing registration
	// (a replacing Prepare, Close) must find the pin it releases, or the
	// pin taken afterwards would never be dropped.
	m.pinLive(g.releaseID())

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		m.dropGeneration(g)
		m.unpinLive(g.releaseID())
		return nil, errors.New("playback: shutting down")
	}
	// Distinct picked-release flights can race to register the same
	// user/client/title. Keep the first completed session and discard the
	// losing source instead of overwriting byIdent and leaking a live stream.
	if existing := m.byIdent[id]; existing != nil {
		m.mu.Unlock()
		m.dropGeneration(g)
		m.unpinLive(g.releaseID())
		// Concurrent flights with different exactness must never let an exact
		// caller inherit a fallback-enabled session, even for the same release.
		current := existing.current()
		if existing.exact != exact || (prefer != "" && (current == nil || (current.releaseID() != prefer && (exact || existing.prefer != prefer)))) {
			return nil, core.ErrNotAvailable
		}
		return existing, nil
	}
	var replaced []string
	// Nobody waits for an abandoned flight: it must not end the client's
	// other playback, which may be the title it went on to.
	abandoned := f.waiters == 0 && !f.detached
	for _, o := range m.sessions {
		// Plex leaves cross-title supersession to the broker, which knows
		// whether the requests describe separate players on the same device.
		if caps.Protocol != "plex" && !deferSupersession && !abandoned && o.ident.userID == id.userID && o.ident.clientID == id.clientID && o.ident.surface == id.surface && o.ident.key != id.key {
			replaced = append(replaced, o.id)
		}
	}
	m.unreserveLocked(id)
	registered = true
	m.sessions[s.id] = s
	m.byIdent[id] = s
	s.mu.Lock()
	s.registered = true
	s.mu.Unlock()
	m.mu.Unlock()

	for _, old := range replaced {
		log.Debug("client switched titles; replacing session", "old", old)
		m.Stop(old)
	}
	m.reg.poke()
	m.saveResume(ctx, s, g)
	if rec, ok := m.deps.Cache.(core.CacheProvenanceRecorder); ok {
		rec.RecordProvenance(core.CacheProvenance{ReleaseID: g.releaseID(), RatingKey: s.title.Key, File: g.src.Name(), Size: g.src.Size(), Source: releaseLabel(g.res.Release), Indexer: g.res.Release.Indexer, Origin: sourceOrigin(g.src, g.res.Release), Title: cacheTitle(*s.title), Cause: core.CacheCausePlaying, Play: true})
	} else if c, ok := m.deps.Cache.(core.CachePlayRecorder); ok {
		c.RecordPlay(g.releaseID(), cacheTitle(*s.title), g.src.Size())
	}
	ginfo := g.infoSnapshot()
	if s.caps.ForcedOverrideApplied {
		log.Debug("forced device override replaced a runtime declaration", "device", s.caps.Device, "product", s.caps.Product)
	}
	log.Debug("playback session started", "release", g.res.Release.Name,
		"container", ginfo.Container, "size", g.src.Size(), "duration", ginfo.Duration, "estimated", ginfo.Estimated)
	m.emitEvent("start", s, nil)
	return s, nil
}

// Check the opened file, not the cached menu entry, before returning the
// active session to a switch. The candidate never enters the live registry.
func (m *Manager) matchVersionSwitchSource(candidate *session, g *generation, id string) *core.PlaySession {
	active := m.lookup(id)
	if active == nil || candidate.ident.userID != active.ident.userID || candidate.ident.clientID != active.ident.clientID ||
		candidate.ident.surface != active.ident.surface || candidate.ident.key != active.ident.key {
		return nil
	}
	current := active.snapshot(m.now())
	if current.SourceReleaseID() != g.releaseID() || current.SegmentStart != segmentStart(candidate.title, g.res.Release, g.src, g.infoSnapshot().Duration) {
		return nil
	}
	revision := core.SourceRevision(current)
	if revision == "" || revision != core.SourceRevision(&core.PlaySession{Key: candidate.ident.key, Source: g.src}) {
		return nil
	}
	resolved := *g.res
	current.Resolution = &resolved
	return current
}

func (m *Manager) lookup(id string) *session {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.sessions[id]
}

func (m *Manager) pauseRetention() time.Duration {
	if d := m.config().Server.PausedStreamRetention(); d > 0 {
		return d
	}
	if m.opts.PauseRetention > 0 {
		return m.opts.PauseRetention
	}
	return core.PausedSessionRetention
}

// sessionLiveness evaluates s under the shared core liveness rule.
func (m *Manager) sessionLiveness(s *session, now time.Time) core.SessionLiveness {
	if s == nil {
		return core.SessionLiveness{State: core.SessionLivenessStopped, Expired: true}
	}
	s.mu.Lock()
	in := core.SessionLivenessInput{
		Closed:           s.closed,
		PreparedOnly:     s.preparedOnly,
		StoppedBySurface: s.stoppedBySurface,
		BackgroundHeld:   s.preparedOnly && s.backgroundHold.active(now),
		StopAt:           s.stopAt,
		StartedAt:        s.startedAt,
		OpenedAt:         s.openedAt,
		IsHLS:            s.decision == core.DecisionTranscode || s.decision == core.DecisionRemux,
		ViewerState:      s.viewerState,
		PausedAt:         s.pausedAt,
		LastProgressAt:   s.lastProgressAt,
		HasPosition:      !s.viewerAt.IsZero(),
		ActiveReads:      s.activeReads.Load(),
		MediaBytes:       s.mediaBytes.Load(),
		LastMediaAt:      s.lastMediaAt,
		LastActive:       s.lastActive,
		StartupGrace:     m.opts.StreamActivityTimeout,
		IdleTimeout:      m.opts.IdleTimeout,
		PauseRetention:   m.pauseRetention(),
	}
	encodedOutput := s.encodedOutput
	s.mu.Unlock()
	if m.deps.HLSLookup != nil {
		if hls, ok := m.deps.HLSLookup(s.id); ok && hls != nil {
			in.IsHLS = true
			if _, progressive := hls.(core.HTTPSession); progressive && encodedOutput {
				return core.EvaluateSessionLiveness(in, now)
			}
			var la time.Time
			if tracker, ok := hls.(core.MediaAccessTracker); ok {
				la = tracker.LastMediaAccess()
			} else {
				la = hls.LastAccess()
			}
			if la.After(in.LastMediaAt) {
				in.LastMediaAt = la
			}
		}
	}
	return core.EvaluateSessionLiveness(in, now)
}

// sessionCountsForLimit reports whether s occupies a stream-limit slot under
// the shared liveness rule and any surface-specific retention.
func (m *Manager) sessionCountsForLimit(s *session, now time.Time) bool {
	return countsSourceForLimit(s.ident, m.sessionLiveness(s, now))
}

func countsSourceForLimit(id identity, l core.SessionLiveness) bool {
	// A warm range source can serve its next range without a new Prepare.
	// Hold its slot until retirement so reusing it cannot bypass admission.
	if id.surface == "webdav" || id.staticRead {
		return l.State != core.SessionLivenessStopped
	}
	return l.CountsForLimit()
}

// SessionActive reports whether a playback session occupies a stream-limit slot.
func (m *Manager) SessionActive(id string) bool {
	return m.sessionCountsForLimit(m.lookup(id), m.now())
}

// SessionVisible reports whether a playback session is visible in Activity and
// Overview under the shared liveness rule (playing or explicitly paused).
func (m *Manager) SessionVisible(id string) bool {
	return m.sessionLiveness(m.lookup(id), m.now()).Visible()
}

// SessionLiveness reports the current liveness state of a playback session.
func (m *Manager) SessionLiveness(id string) core.SessionLivenessState {
	return m.sessionLiveness(m.lookup(id), m.now()).State
}

// BeginMediaRead records an active client media or segment read and returns
// a function to call when the response ends.
func (m *Manager) BeginMediaRead(id string) func() {
	s := m.lookup(id)
	if s == nil {
		return func() {}
	}
	s.activeReads.Add(1)
	s.touchMedia(m.now())
	return func() {
		s.activeReads.Add(-1)
		s.touchMedia(m.now())
	}
}

// TrackEncodedDelivery attaches an encoder media response to its
// source session. Only successful client writes count as media, and the
// response keeps the session active until the writer is finished.
func (m *Manager) TrackEncodedDelivery(id string) (record func(int), finish func()) {
	s := m.lookup(id)
	if s == nil {
		return func(int) {}, func() {}
	}
	s.mu.Lock()
	s.encodedOutput = true
	s.mu.Unlock()
	active := false
	return func(n int) {
			if !active {
				active = true
				s.activeReads.Add(1)
			}
			s.recordMediaBytes(n, m.now())
			if n > 0 {
				m.recordDeliveredRelease(s, s.current())
			}
		}, func() {
			if active {
				s.touchMedia(m.now())
				s.activeReads.Add(-1)
			}
		}
}

// Session returns a snapshot of a live session.
func (m *Manager) Session(id string) (*core.PlaySession, bool) {
	s := m.lookup(id)
	if s == nil {
		return nil, false
	}
	return m.snapshotWithEncoder(s, m.now()), true
}

func (m *Manager) snapshotWithEncoder(s *session, now time.Time) *core.PlaySession {
	ps := s.snapshot(now)
	ps.Liveness = m.sessionLiveness(s, now).State
	if m.deps.HLSLookup == nil {
		return ps
	}
	hls, ok := m.deps.HLSLookup(s.id)
	if !ok || hls == nil {
		return ps
	}
	if source, ok := hls.(interface{ EncoderStatus() *core.EncoderStatus }); ok {
		ps.Encoder = source.EncoderStatus()
		if e := ps.Encoder; e != nil {
			s.mu.Lock()
			if !s.viewerAt.IsZero() {
				p := s.viewerPosition
				e.PlayerPosition = &p
			}
			e.RecoveryReason, e.Runway = s.encoderRecoveryReason, s.encoderRunway
			s.mu.Unlock()
			ps.Decision, ps.DecisionVideoCopy, ps.DecisionAudioCopy = e.Decision.Kind, e.Decision.VideoCopy, e.Decision.AudioCopy
			ps.DecisionReason = e.Decision.Reason
			decision := e.Decision
			ps.DeliveryDecision = &decision
		}
	}
	return ps
}

// SessionFor finds the live session of a client for a title.
func (m *Manager) SessionFor(userID int64, clientID string, key core.RatingKey) (*core.PlaySession, bool) {
	m.mu.Lock()
	s := m.byIdent[identity{userID: userID, clientID: clientID, key: key}]
	m.mu.Unlock()
	if s == nil {
		return nil, false
	}
	return s.snapshot(m.now()), true
}

// PlexSessionForPart finds the newest Plex source belonging to this viewer.
// A variant part may only reuse the release that it names.
func (m *Manager) PlexSessionForPart(userID int64, key core.RatingKey, release string) (*core.PlaySession, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var best *session
	for _, s := range m.sessions {
		if s.closed || s.ident.surface != "" || s.ident.userID != userID || s.ident.key != key {
			continue
		}
		s.mu.Lock()
		prepared := s.preparedOnly
		s.mu.Unlock()
		if prepared {
			continue
		}
		if g := s.current(); g == nil || (release != "" && g.releaseID() != release) {
			continue
		}
		if best == nil || s.startedAt.After(best.startedAt) || (s.startedAt.Equal(best.startedAt) && s.id > best.id) {
			best = s
		}
	}
	if best == nil {
		return nil, false
	}
	return best.snapshot(m.now()), true
}

func (m *Manager) SessionForSurface(surface string, userID int64, clientID string, key core.RatingKey, release string, exact bool) (*core.PlaySession, bool) {
	return m.sessionForSurface(surface, userID, clientID, key, release, exact, false)
}

func (m *Manager) SessionForStaticRead(surface string, userID int64, clientID string, key core.RatingKey, release string, exact bool) (*core.PlaySession, bool) {
	return m.sessionForSurface(surface, userID, clientID, key, release, exact, true)
}

func (m *Manager) sessionForSurface(surface string, userID int64, clientID string, key core.RatingKey, release string, exact, staticRead bool) (*core.PlaySession, bool) {
	surf := m.playbackSurface(surface)
	m.mu.Lock()
	s := m.byIdent[identity{userID: userID, clientID: clientID, key: key, surface: surf, staticRead: staticRead, variant: release, exact: exact}]
	if s == nil && release != "" {
		if def := m.byIdent[identity{userID: userID, clientID: clientID, key: key, surface: surf, staticRead: staticRead}]; def != nil && !def.closed {
			if g := def.current(); g != nil && g.releaseID() == release {
				s = def
			}
		}
	}
	if s == nil && !exact {
		for id, cand := range m.byIdent {
			if cand == nil || cand.closed || id.discNavigation || id.userID != userID || id.clientID != clientID || id.key != key || id.surface != surf || id.staticRead != staticRead {
				continue
			}
			if g := cand.current(); g != nil && (release == "" || g.releaseID() == release) {
				s = cand
				break
			}
		}
	}
	m.mu.Unlock()
	if s == nil {
		return nil, false
	}
	return s.snapshot(m.now()), true
}

// SessionForSurfaceClient finds the live session for this surface and
// client, including variant-scoped identities that SessionFor misses. A
// client can hold a prepared variant next to the source it opened: the
// opened one wins, and among several the latest started.
func (m *Manager) SessionForSurfaceClient(surface string, userID int64, clientID string, key core.RatingKey) (*core.PlaySession, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	surf := m.playbackSurface(surface)
	now := m.now()
	var best *core.PlaySession
	for _, s := range m.byIdent {
		if s == nil || s.ident.userID != userID || s.ident.clientID != clientID || s.ident.key != key || s.ident.surface != surf {
			continue
		}
		snap := s.snapshot(now)
		if best == nil || (best.PreparedOnly && !snap.PreparedOnly) || (best.PreparedOnly == snap.PreparedOnly && snap.StartedAt.After(best.StartedAt)) {
			best = snap
		}
	}
	return best, best != nil
}

// MarkSurfaceOpened changes Activity visibility only after broker admission.
func (m *Manager) MarkSurfaceOpened(id string) bool {
	return m.setSurfacePrepared(id, false)
}

// MarkSurfacePrepared hides a source after its final frontend session stops
// while another scoped plan still holds the source lease.
func (m *Manager) MarkSurfacePrepared(id string) bool {
	return m.setSurfacePrepared(id, true)
}

func (m *Manager) setSurfacePrepared(id string, prepared bool) bool {
	m.mu.Lock()
	s := m.sessions[id]
	if s == nil {
		m.mu.Unlock()
		return false
	}
	now := m.now()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		m.mu.Unlock()
		return false
	}
	if !prepared && s.ident.replacement && m.byIdent[s.ident] == s {
		// The broker has taken ownership. Leave disposal of the old source
		// to its session lease, which may still be serving a handover.
		current := s.ident
		current.replacement = false
		delete(m.byIdent, s.ident)
		m.byIdent[current] = s
		s.alias, s.hasAlias = current, true
	}
	m.mu.Unlock()
	changed := s.preparedOnly != prepared
	s.preparedOnly = prepared
	if prepared {
		s.addonPlay.Cancel()
		s.stoppedBySurface = true
	} else {
		s.stoppedBySurface = false
		s.openedAt = now
		s.lastActive = now
		s.stopAt = time.Time{}
		if s.viewerState == "stopped" {
			s.setViewerStateLocked("", now)
		}
	}
	s.mu.Unlock()
	m.reg.poke()
	if changed {
		m.emitEvent("surface", s, nil)
	}
	return true
}

// addBuffered reports how far media is ready ahead of the current playhead.
// HLS sessions publish a decoded buffer; direct sources report downloaded
// read-ahead bytes.
func (m *Manager) addBuffered(ps *core.PlaySession) {
	if ps == nil {
		return
	}
	if m.deps.HLSLookup != nil {
		if hls, ok := m.deps.HLSLookup(ps.ID); ok && hls != nil {
			if src, ok := hls.(core.RecoveryBufferSource); ok {
				b := src.RecoveryBuffer()
				if b.ReadyUntil > b.Position {
					ps.BufferedUntil = b.ReadyUntil
					ps.BufferedBytes = bytesForDuration(ps.Info, b.ReadyUntil-b.Position)
					return
				}
			}
		}
	}
	src, ok := ps.Source.(core.BufferedSource)
	if !ok {
		return
	}
	ps.BufferedBytes = src.BufferedAhead()
	if ps.BufferedBytes <= 0 || ps.Info.Size <= 0 || ps.Info.Duration <= 0 {
		return
	}
	ahead := time.Duration(float64(ps.BufferedBytes) / float64(ps.Info.Size) * float64(ps.Info.Duration))
	pos := time.Duration(0)
	if ps.ViewOffset != nil {
		pos = time.Duration(*ps.ViewOffset) * time.Millisecond
	}
	ps.BufferedUntil = pos + ahead
}

// addReserved counts a completed source reserve (reserve.go) as read-ahead
// for direct play, like the engine's own play-ahead. An HLS session keeps its
// published-segment buffer, which is what the player can actually use.
func (m *Manager) addReserved(s *session, ps *core.PlaySession) {
	if ps == nil {
		return
	}
	if m.deps.HLSLookup != nil {
		if hls, ok := m.deps.HLSLookup(ps.ID); ok && hls != nil {
			return
		}
	}
	g := s.current()
	r := &s.reserve
	r.mu.Lock()
	until := r.until
	done := !r.running && r.generation == g && g != nil
	r.mu.Unlock()
	if !done || until <= ps.BufferedUntil {
		return
	}
	pos := time.Duration(0)
	if ps.ViewOffset != nil {
		pos = time.Duration(*ps.ViewOffset) * time.Millisecond
	}
	if until <= pos {
		return
	}
	ps.BufferedUntil = until
	ps.BufferedBytes = max(ps.BufferedBytes, bytesForDuration(ps.Info, until-pos))
}

func bytesForDuration(info core.MediaInfo, d time.Duration) int64 {
	if d <= 0 || info.Size <= 0 || info.Duration <= 0 {
		return 0
	}
	return int64(float64(info.Size) * float64(d) / float64(info.Duration))
}

// Sessions returns snapshots of every live session, oldest first.
func (m *Manager) Sessions() []*core.PlaySession {
	m.mu.Lock()
	list := make([]*session, 0, len(m.sessions))
	for _, s := range m.sessions {
		list = append(list, s)
	}
	m.mu.Unlock()
	now := m.now()
	out := make([]*core.PlaySession, 0, len(list))
	for _, s := range list {
		ps := m.snapshotWithEncoder(s, now)
		m.addBuffered(ps)
		m.addReserved(s, ps)
		out = append(out, ps)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].StartedAt.Equal(out[j].StartedAt) {
			return out[i].StartedAt.Before(out[j].StartedAt)
		}
		return out[i].ID < out[j].ID
	})
	return out
}

// HoldsKey reports whether any live session, playing or paused, holds the
// RatingKey. A finished play still holds it until the idle expiry.
func (m *Manager) HoldsKey(key core.RatingKey) bool {
	if m == nil {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range m.sessions {
		if s != nil && !s.closed && s.ident.key == key {
			return true
		}
	}
	return false
}

// KeepAlive checks an existing session and renews control activity only for
// sessions that have already started or been explicitly paused. An open
// control stream is not media delivery or a new play: it never prevents a
// never-started session from expiring after AbandonedSessionTimeout or a
// client stop from completing.
func (m *Manager) KeepAlive(id string) bool {
	s := m.lookup(id)
	if s == nil {
		return false
	}
	now := m.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	if !s.lastMediaAt.IsZero() || s.mediaBytes.Load() > 0 || !s.lastProgressAt.IsZero() || !s.viewerAt.IsZero() || s.viewerState == "playing" || s.viewerState == "paused" {
		s.lastActive = now
	}
	return true
}

// Stop ends a session: its source is closed once reads finish, its live
// pin is dropped and its HLS session, if any, is stopped.
func (m *Manager) Stop(id string) {
	m.mu.Lock()
	s := m.sessions[id]
	if s == nil {
		m.mu.Unlock()
		return
	}
	g := m.detachSessionLocked(s)
	m.mu.Unlock()
	m.finishSessionStop(s, g)
}

// Caller holds m.mu; no I/O or backend cleanup occurs here.
func (m *Manager) detachSessionLocked(s *session) *generation {
	delete(m.sessions, s.id)
	if m.byIdent[s.ident] == s {
		delete(m.byIdent, s.ident)
		delete(m.channelGroups, s.ident)
	}
	if s.hasAlias && m.byIdent[s.alias] == s {
		delete(m.byIdent, s.alias)
		delete(m.channelGroups, s.alias)
	}
	s.mu.Lock()
	s.closed = true
	s.addonPlay.Cancel()
	if s.stopCancel != nil {
		s.stopCancel()
	}
	g := s.cur
	s.mu.Unlock()
	if g != nil {
		delete(m.tokens, g.sess.id+"/"+g.token)
	}
	s.sources.seal()
	return g
}

func (m *Manager) finishSessionStop(s *session, g *generation) {
	id := s.id
	// Announce detach before source/transcoder cleanup so open consoles and
	// cluster peers drop the ended stream immediately even if Close blocks.
	m.reg.poke()
	if stopEv, ok := timelineStopEvent(s, m.now()); ok {
		m.recordTimeline(s, stopEv)
	}
	m.emitEvent("stop", s, nil)
	if g != nil {
		g.retire()
		m.unpinLive(g.releaseID())
	}
	if hls, ok := m.deps.HLSLookup(id); ok && hls != nil {
		m.deps.Transcoder.Stop(hls.ID())
	}
	m.kickPins()
	m.log.Debug("playback session ended", "session", id, "key", s.ident.key, "bytes", s.bytes.Load())
}

// InputURL is the loopback URL ffmpeg reads the session's current source
// from; "" for an unknown session. The URL changes on failover.
func (m *Manager) InputURL(id string) string {
	s := m.lookup(id)
	if s == nil {
		return ""
	}
	return m.urlFor(s.current())
}

// SourceKey names the release the session currently reads, the same for
// every session of that release, so work derived from the file (an
// extracted subtitle track) can be shared; "" when there is none.
func (m *Manager) SourceKey(id string) string {
	s := m.lookup(id)
	if s == nil {
		return ""
	}
	return s.current().releaseID()
}

// SourceReader is a session-scoped ReaderAt over the current generation.
// The closer releases the generation hold; call it when the read is done.
func (m *Manager) SourceReader(id string) (io.ReaderAt, int64, func(), bool) {
	s := m.lookup(id)
	if s == nil {
		return nil, 0, nil, false
	}
	g := s.current()
	if g == nil || g.src == nil || !g.acquire() {
		return nil, 0, nil, false
	}
	return g.src, g.src.Size(), func() { g.release() }, true
}

// SessionContext is cancelled when the session stops.
func (m *Manager) SessionContext(id string) context.Context {
	s := m.lookup(id)
	if s == nil {
		return nil
	}
	return s.stopCtx
}

func (m *Manager) urlFor(g *generation) string {
	return m.baseURL + "/src/" + g.sess.id + "/" + g.token
}

// SetDecision records the delivery decision actually started for a
// session, shown in Sessions(). The session broker calls it when it (or
// the Plex adapter through it) starts a remux, transcode or direct
// stream, so the reported decision follows the current delivery. A
// remux/transcode decision satisfies a pending RequiresRemux.
func (m *Manager) SetDecision(id string, d core.Decision) {
	if d.Kind == "" {
		return
	}
	if s := m.lookup(id); s != nil {
		s.mu.Lock()
		first := s.deliveryDecision == nil
		chapters, chapterSource := 0, "none"
		if first && s.cur != nil {
			s.cur.mu.Lock()
			info := &s.cur.info
			if !info.Estimated && info.Video() != nil && (info.ChaptersProbed || len(info.Chapters) > 0) {
				chapters, chapterSource = len(info.Chapters), "probe"
			}
			s.cur.mu.Unlock()
		}
		changed := s.decision != d.Kind || s.decisionReason != d.Reason
		hasVideo := s.cur == nil || len(s.cur.info.Streams) == 0 || s.cur.info.Video() != nil
		s.decision, s.explicit = d.Kind, true
		s.deliveryDecision = &d
		s.decisionReason = d.Reason
		s.decisionVideoCopy, s.decisionAudioCopy = hasVideo && d.VideoCopy, d.AudioCopy
		if d.Kind == core.DecisionDirectPlay {
			// Direct play copies existing streams by definition; callers may
			// pass a zero-value Decision beyond the kind.
			s.decisionVideoCopy, s.decisionAudioCopy = hasVideo, true
		}
		if d.Kind == core.DecisionRemux || d.Kind == core.DecisionTranscode {
			s.requiresRemux = false
		}
		s.mu.Unlock()
		if first {
			m.log.Info("playback chapters", "session", s.id, "client_id", s.ident.clientID,
				"chapters", chapters, "source", chapterSource)
		}
		if changed {
			if hasVideo {
				m.log.Info("playback delivery decision", "session", s.id, "decision", d.Kind, "videoCopy", d.VideoCopy, "audioCopy", d.AudioCopy, "reason", d.Reason)
			} else {
				m.log.Info("playback delivery decision", "session", s.id, "decision", d.Kind, "audioCopy", d.AudioCopy, "reason", d.Reason)
			}
		}
		m.noteDecisionTimeline(s, d)
		m.emitEvent("update", s, nil)
	}
}

// RequiresRemux reports whether the session must be (re)started as a
// zero-encode remux instead of direct play (see core.RemuxRequirer).
func (m *Manager) RequiresRemux(sessionID string) bool {
	s := m.lookup(sessionID)
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.requiresRemux
}

// Timeline renews a viewer's lease while playing or paused. Buffering alone
// cannot preserve a failed stream; stopped ends it after Options.StoppedGrace.
func (m *Manager) Timeline(userID int64, key core.RatingKey, state string) {
	now := m.now()
	m.mu.Lock()
	if state == "stopped" {
		for k, f := range m.flights {
			if k.id.userID == userID && k.id.key == key {
				f.addonPlay.Cancel()
			}
		}
	}
	var list []*session
	for _, s := range m.sessions {
		if s.ident.userID == userID && s.ident.key == key {
			list = append(list, s)
		}
	}
	m.mu.Unlock()
	for _, s := range list {
		if state == "stopped" {
			s.mu.Lock()
			s.stopAt = now.Add(m.opts.StoppedGrace)
			s.addonPlay.Cancel()
			s.setViewerStateLocked("stopped", now)
			s.invalidateDirectRetryLocked()
			s.mu.Unlock()
		} else if state == "playing" || state == "paused" {
			s.touchTimeline(now)
			s.mu.Lock()
			s.setViewerStateLocked(state, now)
			if state == "paused" {
				s.invalidateDirectRetryLocked()
			}
			s.mu.Unlock()
		}
	}
	if state == "stopped" || state == "paused" {
		m.reg.poke()
		if state == "stopped" {
			m.kickPins()
		}
	}
}

// ClientCaps returns the capabilities to resolve related titles (the next
// episode) with: those of the user's live session for key (live=true), else
// of the user's most recent Prepare.
func (m *Manager) ClientCaps(userID int64, key core.RatingKey) (caps core.ClientCaps, live bool, ok bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var best *session
	for _, s := range m.sessions {
		if s.ident.userID == userID && s.ident.key == key {
			if best == nil || s.startedAt.After(best.startedAt) {
				best = s
			}
		}
	}
	if best != nil {
		return best.caps, true, true
	}
	c, ok := m.lastCaps[userID]
	return c, false, ok
}

// ActiveFor reports whether the user has a live session for the title.
func (m *Manager) ActiveFor(userID int64, key core.RatingKey) bool {
	_, live, _ := m.ClientCaps(userID, key)
	return live
}

// janitor expires idle and stopped sessions.
func (m *Manager) janitor() {
	every := m.opts.IdleTimeout / 4
	if every > 30*time.Second {
		every = 30 * time.Second
	}
	if every < time.Second {
		every = time.Second
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-t.C:
			m.expire()
		}
	}
}

// expire stops sessions that have expired under the shared liveness rule:
// stopped sessions past their grace, never-started sessions past
// AbandonedSessionTimeout (~2m), idle sessions past IdleTimeout, and paused
// sessions past PausedSessionRetention.
func (m *Manager) expire() {
	now := m.now()
	m.mu.Lock()
	list := make([]*session, 0, len(m.sessions))
	for _, s := range m.sessions {
		list = append(list, s)
	}
	m.mu.Unlock()
	for _, s := range list {
		l := m.sessionLiveness(s, now)
		if l.Expired {
			m.log.Debug("session expired", "session", s.id, "liveness", l.State)
			m.Stop(s.id)
		}
	}
}

// BackgroundReadMeter snapshots one source generation's byte counter. The
// meter remains readable after source retirement without keeping source I/O open.
func (m *Manager) BackgroundReadMeter(id string) func() int64 {
	s := m.lookup(id)
	if s == nil {
		return func() int64 { return 0 }
	}
	g := s.current()
	if g == nil {
		return func() int64 { return 0 }
	}
	counter := &g.backgroundReadBytes
	return counter.Load
}

// BackgroundErrorMeter remains readable after the held source is retired.
func (m *Manager) BackgroundErrorMeter(id string) func() int64 {
	s := m.lookup(id)
	if s == nil {
		return func() int64 { return 0 }
	}
	g := s.current()
	if g == nil {
		return func() int64 { return 0 }
	}
	counter := &g.backgroundReadErrors
	return counter.Load
}

func (m *Manager) DrainBackgroundSource(ctx context.Context, id string) error {
	s := m.lookup(id)
	if s == nil {
		return core.ErrNotAvailable
	}
	g := s.current()
	if g == nil {
		return core.ErrNotAvailable
	}
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for g.backgroundRequests.Load() > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
	return nil
}
