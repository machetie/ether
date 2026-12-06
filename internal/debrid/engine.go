package debrid

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"github.com/braedonsaunders/ether/internal/httpclient"
	"github.com/braedonsaunders/ether/internal/retryafter"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptrace"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/braedonsaunders/ether/internal/config"
	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/egress"
	"github.com/braedonsaunders/ether/internal/lru"
)

// Streaming parameters. The segment cache stores fixed blocks; HTTP range
// requests span runs of blocks whose length grows from one block (fast
// first byte) towards ChunkBytes.
const (
	defaultBlockSize    = 512 << 10 // cache unit and first-request size
	defaultMaxRunBytes  = 8 << 20   // config.Debrid.ChunkBytes default
	freshRunBlocks      = 8         // first request at a new position: 4 MiB of 512 KiB blocks
	defaultConnections  = 4         // config.Debrid.MaxConnections default
	minReadAheadBytes   = 8 << 20
	maxReadAheadBytes   = 32 << 20
	readAheadSeconds    = 10 // adaptive window: seconds of measured reader consumption
	memBlocksPerFile    = 24 // in-memory blocks per open file (12 MiB)
	defaultHedgeDelay   = 400 * time.Millisecond
	idleFileTTL         = 15 * time.Minute
	pinnedHeadBytes     = 4 << 20
	pinnedTailBytes     = 32 << 20 // includes large Android MKV Cues windows (#326)
	tailPrefetchBytes   = 2 << 20  // container index (MKV Cues / MP4 moov) at the end
	maxRangeAttempts    = 4
	maxLinkFailures     = 3
	readAtDefaultBudget = 2 * time.Minute
	// bodyStallTimeout bounds a media read that receives no bytes at all.
	// The transport only times out headers; a CDN connection that stays
	// open but stops sending would otherwise hold a block's flight (and
	// every reader waiting on it) for the file's lifetime.
	bodyStallTimeout = 15 * time.Second
	// pluginFirstByteWait bounds the wait for the FIRST body byte of a
	// demand read on a plugin direct stream (Payload.PluginStream). An
	// Easynews region nobody has read recently needs 30-150 s before its
	// first byte (measured), far past bodyStallTimeout; cancelling and
	// re-asking does not shorten it, so the demand read holds one
	// connection. Later bytes keep bodyStallTimeout.
	pluginFirstByteWait = 180 * time.Second
)

// errRunCancelled marks blocks whose read-ahead run was cancelled by a
// seek; a reader waiting on one simply fetches it again.
var errRunCancelled = errors.New("debrid: read-ahead cancelled")

// errBodyStalled is a media response that delivered no bytes for
// bodyStallTimeout; the read is retried from the block it stopped in.
var errBodyStalled = errors.New("debrid: media response stalled")

// errFirstByteStalled is a plugin stream's demand read that got no body
// byte within pluginFirstByteWait. The wait was the retry budget, so the
// range fails instead of asking again. It is also an errBodyStalled.
var errFirstByteStalled = fmt.Errorf("%w before the first byte", errBodyStalled)

// EngineOptions configure an Engine.
type EngineOptions struct {
	// Inner serves every non-debrid payload (the Usenet stream engine).
	Inner core.Engine
	// Health checks non-debrid payloads; nil when Inner does not implement
	// core.HealthChecker.
	Health core.HealthChecker
	// Cache stores fetched blocks on disk (nil keeps them in memory only).
	Cache core.SegmentCache
	// HTTPClient and HedgeClient read media; they must use separate
	// connection pools so a hedged request opens a fresh connection.
	HTTPClient  *http.Client
	HedgeClient *http.Client
	// WrapMediaTransport wraps each engine-owned media transport while retaining
	// its shared connection cap. Ignored for explicitly supplied clients.
	WrapMediaTransport func(http.RoundTripper) http.RoundTripper
	Logger             *slog.Logger
	Now                func() time.Time
	HedgeDelay         time.Duration // 0 = 400ms; negative disables hedging
	BlockSize          int64         // tests; 0 = 512 KiB
}

// Engine implements core.Engine and core.HealthChecker: debrid payloads
// are served from HTTPS range requests; anything else goes to Inner.
type Engine struct {
	svc   *Service
	inner core.Engine
	inHC  core.HealthChecker
	cache core.SegmentCache
	hc    *http.Client
	hedge *http.Client
	log   *slog.Logger
	now   func() time.Time
	delay time.Duration
	block int64
	stall time.Duration // bodyStallTimeout; tests shorten it
	// firstByte is how long a demand read on a plugin stream waits for the
	// first body byte (pluginFirstByteWait; tests shorten it).
	firstByte time.Duration

	// limit caps connections per media host across both owned transports;
	// backoff spaces requests to a host whose connections keep failing.
	limit   *connCap
	gate    *hostGate
	backoff *hostBackoff

	// hcReplay and hedgeReplay refuse redirects: media reads whose link
	// rides a remembered edge run through them, so a signed URL (and its
	// token, as Go's Referer) never hops to an unvetted host.
	hcReplay, hedgeReplay *http.Client

	// recent records edges that served completed media blocks, per provider
	// account, so a file whose provider-pinned edge died can replay its
	// link on another edge of the same account (see reroute).
	recent recentEdges

	ctx    context.Context
	cancel context.CancelFunc

	mu           sync.Mutex
	files        map[string]*remoteFile
	mediaPauseMu sync.Mutex
	mediaPauses  map[string]mediaPause
	speedChecks  sync.Map // per-file connection channel -> context.CancelFunc

	stats engineCounters

	// Streaming leases (cluster.go), clustered only.
	leaseOnce sync.Once
	leaseKick chan struct{}
	leaseDone chan struct{}
}

type engineCounters struct {
	memHits, diskHits, fetched, bytes, hedges, hedgeWins, refreshes, errors atomic.Int64
	// providerBytes is bytes fetched per debrid account (config ID →
	// *atomic.Int64), so Statistics can show what each account served.
	providerBytes sync.Map
}

func (c *engineCounters) addProviderBytes(provider string, n int64) {
	if provider == "" || n <= 0 {
		return
	}
	v, ok := c.providerBytes.Load(provider)
	if !ok {
		v, _ = c.providerBytes.LoadOrStore(provider, new(atomic.Int64))
	}
	v.(*atomic.Int64).Add(n)
}

// EngineStats is the engine part of the debrid admin status.
type EngineStats struct {
	OpenFiles     int   `json:"openFiles"`
	BlockBytes    int64 `json:"blockBytes"`
	MemoryHits    int64 `json:"memoryHits"`
	DiskHits      int64 `json:"diskHits"`
	BlocksFetched int64 `json:"blocksFetched"`
	BytesFetched  int64 `json:"bytesFetched"`
	Hedges        int64 `json:"hedges"`
	HedgeWins     int64 `json:"hedgeWins"`
	LinkRefreshes int64 `json:"linkRefreshes"`
	Errors        int64 `json:"errors"`
	// ProviderBytes is bytes fetched since start per debrid account ID.
	ProviderBytes map[string]int64 `json:"providerBytes,omitempty"`
}

var (
	_ core.Engine               = (*Engine)(nil)
	_ core.HealthChecker        = (*Engine)(nil)
	_ core.ReleaseHealthChecker = (*Engine)(nil)
)

// Busy debrid CDN edges can take several seconds to accept a connection and
// finish the TLS handshake (5.08s was observed). Failing at 5s threw away
// a handshake about to complete and started another, which is slower again
// on the same node. The generous connect and TLS limits only cover setting
// up the connection; ResponseHeaderTimeout still bounds a server that
// accepts and then never answers, and bodyStallTimeout a stalled body.
const (
	mediaDialTimeout = 10 * time.Second
	mediaTLSTimeout  = 15 * time.Second
)

func newStreamingTransport(limit *connCap) *http.Transport {
	return streamingTransport(limit, egress.CapDebrid)
}

func streamingTransport(limit *connCap, cap egress.Capability) *http.Transport {
	d := &net.Dialer{Timeout: mediaDialTimeout, KeepAlive: 30 * time.Second}
	dial := d.DialContext
	if limit != nil {
		dial = limit.wrap(dial)
	}
	return &http.Transport{
		Proxy:                 egress.ProxyFunc(cap),
		DialContext:           dial,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   16,
		IdleConnTimeout:       120 * time.Second,
		TLSHandshakeTimeout:   mediaTLSTimeout,
		ResponseHeaderTimeout: 15 * time.Second,
		ExpectContinueTimeout: time.Second,
		ReadBufferSize:        64 << 10,
		WriteBufferSize:       16 << 10,
	}
}

// NewEngine wraps inner with debrid streaming.
func NewEngine(svc *Service, opts EngineOptions) *Engine {
	e := &Engine{svc: svc, inner: opts.Inner, inHC: opts.Health, cache: opts.Cache, hc: opts.HTTPClient, hedge: opts.HedgeClient,
		log: opts.Logger, now: opts.Now, delay: opts.HedgeDelay, block: opts.BlockSize, stall: bodyStallTimeout, firstByte: pluginFirstByteWait, files: map[string]*remoteFile{}}
	if e.inHC == nil {
		e.inHC, _ = opts.Inner.(core.HealthChecker)
	}
	// The primary and hedge pools share one per-host connection cap: the
	// CDN counts every open connection from this server.
	limit := newConnCap(defaultHostConnections)
	limit.dialGap = 250 * time.Millisecond
	var owned []*http.Transport
	client := func(t *http.Transport) *http.Client {
		var transport http.RoundTripper = t
		if opts.WrapMediaTransport != nil {
			transport = opts.WrapMediaTransport(transport)
		}
		return &http.Client{Transport: transport}
	}
	if e.hc == nil {
		t := newStreamingTransport(limit)
		owned = append(owned, t)
		e.hc = client(t)
	}
	if e.hedge == nil {
		t := newStreamingTransport(limit)
		owned = append(owned, t)
		e.hedge = client(t)
	}
	e.hcReplay = noRedirect(e.hc)
	e.hedgeReplay = noRedirect(e.hedge)
	limit.closeIdle = func() {
		for _, t := range owned {
			t.CloseIdleConnections()
		}
	}
	if e.log == nil {
		e.log = slog.Default()
	}
	limit.log = e.log
	e.limit = limit
	e.gate = newHostGate(limit)
	e.gate.log = e.log
	e.backoff = newHostBackoff(e.log)
	if e.now == nil {
		e.now = time.Now
	}
	if e.delay == 0 {
		e.delay = defaultHedgeDelay
	}
	if e.block <= 0 {
		e.block = defaultBlockSize
	}
	if svc != nil {
		svc.setMediaPauseHooks(e.checkMediaPause, e.pauseMedia)
	}
	e.ctx, e.cancel = context.WithCancel(context.Background())
	return e
}

// Inner returns the wrapped engine.
func (e *Engine) Inner() core.Engine { return e.inner }

// Close cancels in-flight fetches and drops this node's streaming leases.
// The inner engine is closed by its owner.
func (e *Engine) Close() error {
	e.cancel()
	e.leaseOnce.Do(func() {}) // no worker may start after Close
	if e.leaseDone != nil {
		select {
		case <-e.leaseDone:
		case <-time.After(10 * time.Second):
		}
	}
	return nil
}

// Stats reports engine counters.
func (e *Engine) Stats() EngineStats {
	e.mu.Lock()
	open := 0
	for _, f := range e.files {
		if f.refs > 0 {
			open++
		}
	}
	e.mu.Unlock()
	var byProvider map[string]int64
	e.stats.providerBytes.Range(func(k, v any) bool {
		if byProvider == nil {
			byProvider = map[string]int64{}
		}
		byProvider[k.(string)] = v.(*atomic.Int64).Load()
		return true
	})
	return EngineStats{OpenFiles: open, BlockBytes: e.block, MemoryHits: e.stats.memHits.Load(), DiskHits: e.stats.diskHits.Load(),
		BlocksFetched: e.stats.fetched.Load(), BytesFetched: e.stats.bytes.Load(), Hedges: e.stats.hedges.Load(),
		HedgeWins: e.stats.hedgeWins.Load(), LinkRefreshes: e.stats.refreshes.Load(), Errors: e.stats.errors.Load(),
		ProviderBytes: byProvider}
}

// tuning reads the live config knobs.
func (e *Engine) tuning() (maxRunBlocks int64, conns int, fixedAhead int64) {
	cfg := e.svc.Config()
	run := cfg.ChunkBytes
	if run <= 0 {
		run = defaultMaxRunBytes
	}
	maxRunBlocks = max(1, run/e.block)
	conns = cfg.MaxConnections
	if conns <= 0 {
		conns = defaultConnections
	}
	switch {
	case cfg.ReadAheadChunks < 0:
		fixedAhead = -1
	case cfg.ReadAheadChunks > 0:
		fixedAhead = int64(cfg.ReadAheadChunks) * run
	}
	return maxRunBlocks, conns, fixedAhead
}

// Open implements core.Engine. With a fresh link already known (the usual
// case after a detail-page prewarm) it makes no provider API call and no
// request: the first read is served from the cache or one range GET.
func (e *Engine) Open(ctx context.Context, releaseID string, payload []byte) (core.MediaSource, error) {
	if !IsPayload(payload) {
		return e.inner.Open(ctx, releaseID, payload)
	}
	f, err := e.acquireFile(ctx, releaseID, payload)
	if err != nil {
		return nil, err
	}
	s := &httpSource{f: f, last: -2, priority: func() bool { return callerUrgent(ctx) }}
	p, _ := f.payload()
	if err := e.checkMediaPause(p.Provider, p.URL); err != nil {
		e.releaseFile(f)
		return nil, err
	}
	if !p.IsDirect() && !p.IsPluginProvider() {
		s.speedAccount = e.svc.entryByID(p.Provider)
	}
	s.raCtx, s.raCancel = newSeekEpoch(f.ctx)
	if p.isCompressedZip() {
		return &zipDeflateSource{
			httpSource: s,
			name:       p.Name(),
			method:     p.Zip.Method,
			uncompSize: p.Size,
			crc32:      p.Zip.CRC32,
		}, nil
	}
	return s, nil
}

// zipDeflateSource wraps an httpSource streaming the compressed byte extent of
// a single member inside a provider's server-side ZIP archive so callers that
// support archive extraction (kindstream) can inflate and verify it.
type zipDeflateSource struct {
	*httpSource
	name       string
	method     uint16
	uncompSize int64
	crc32      uint32
}

func (z *zipDeflateSource) CompressedZipMember() (name string, method uint16, uncompressedSize int64, expectedCRC32 uint32) {
	return z.name, z.method, z.uncompSize, z.crc32
}

// Prefetch implements core.Engine. For a debrid payload it pulls
// [offset, offset+length) into the segment cache; from offset 0 it also
// pulls the file's tail, where MKV Cues and MP4 moov usually live, so the
// container index is warm too.
func (e *Engine) Prefetch(ctx context.Context, releaseID string, payload []byte, offset, length int64) error {
	if !IsPayload(payload) {
		return e.inner.Prefetch(ctx, releaseID, payload, offset, length)
	}
	f, err := e.acquireFile(ctx, releaseID, payload)
	if err != nil {
		return err
	}
	defer e.releaseFile(f)
	if offset < 0 {
		offset = 0
	}
	end := min(offset+length, f.size)
	ranges := [][2]int64{{offset, end}}
	if offset == 0 && f.size > end {
		ranges = append(ranges, [2]int64{max(end, f.size-tailPrefetchBytes), f.size})
	}
	return f.prefetch(ctx, ranges)
}

// ListFiles forwards NZB release file listing (exact decoded sizes via PAR2/yEnc
// when available) to the wrapped streaming engine.
func (e *Engine) ListFiles(ctx context.Context, releaseID string, nzbData []byte) ([]core.ReleaseFile, error) {
	if lister, ok := e.inner.(interface {
		ListFiles(context.Context, string, []byte) ([]core.ReleaseFile, error)
	}); ok {
		return lister.ListFiles(ctx, releaseID, nzbData)
	}
	return nil, core.ErrNotAvailable
}

// ListFilesWith forwards NZB release file listing with an opt-in to skip the
// content probe to the wrapped streaming engine.
func (e *Engine) ListFilesWith(ctx context.Context, releaseID string, nzbData []byte, skipProbe bool) ([]core.ReleaseFile, core.ReleaseListStats, error) {
	if lister, ok := e.inner.(interface {
		ListFilesWith(context.Context, string, []byte, bool) ([]core.ReleaseFile, core.ReleaseListStats, error)
	}); ok {
		return lister.ListFilesWith(ctx, releaseID, nzbData, skipProbe)
	}
	return nil, core.ReleaseListStats{}, core.ErrNotAvailable
}

// ListArchiveMembers forwards bounded NZB archive member listing (RAR, 7z, ZIP)
// to the wrapped streaming engine.
func (e *Engine) ListArchiveMembers(ctx context.Context, nzbData []byte) (map[int][]core.ReleaseMember, error) {
	if IsPayload(nzbData) {
		return nil, core.ErrNotAvailable
	}
	if lister, ok := e.inner.(interface {
		ListArchiveMembers(context.Context, []byte) (map[int][]core.ReleaseMember, error)
	}); ok {
		return lister.ListArchiveMembers(ctx, nzbData)
	}
	return nil, core.ErrNotAvailable
}

// NameFiles forwards PAR2/yEnc obfuscated file naming to the wrapped streaming
// engine.
func (e *Engine) NameFiles(ctx context.Context, releaseID string, nzbData []byte) ([]byte, error) {
	if namer, ok := e.inner.(PackNamer); ok {
		return namer.NameFiles(ctx, releaseID, nzbData)
	}
	return nil, core.ErrNotAvailable
}

// CheckArticles forwards bounded Usenet article availability checks to the
// wrapped streaming engine.
func (e *Engine) CheckArticles(ctx context.Context, releaseID string, nzbData []byte) (core.UsenetCheckResult, error) {
	if checker, ok := e.inner.(interface {
		CheckArticles(context.Context, string, []byte) (core.UsenetCheckResult, error)
	}); ok {
		return checker.CheckArticles(ctx, releaseID, nzbData)
	}
	return core.UsenetCheckResult{}, core.ErrNotAvailable
}

// CheckFileArticles forwards a targeted article check to the streaming engine.
func (e *Engine) CheckFileArticles(ctx context.Context, releaseID string, nzbData []byte, target *core.ReleaseTarget) (core.UsenetCheckResult, error) {
	if checker, ok := e.inner.(interface {
		CheckFileArticles(context.Context, string, []byte, *core.ReleaseTarget) (core.UsenetCheckResult, error)
	}); ok {
		return checker.CheckFileArticles(ctx, releaseID, nzbData, target)
	}
	return core.UsenetCheckResult{}, core.ErrNotAvailable
}

// OpenForProbe forwards an NZB metadata-only open to the streaming engine.
func (e *Engine) OpenForProbe(ctx context.Context, releaseID string, data []byte) (core.MediaSource, error) {
	if opener, ok := e.inner.(core.NZBProbeOpener); ok {
		return opener.OpenForProbe(ctx, releaseID, data)
	}
	return nil, core.ErrNotAvailable
}

// Check implements core.HealthChecker. For a debrid payload it confirms a
// direct link is obtainable and that a range request answers 206 with the
// expected size, caching the head block it read; others go to the inner
// checker.
func (e *Engine) Check(ctx context.Context, payload []byte) (bool, error) {
	return e.CheckRelease(ctx, "", payload)
}

// CheckRelease is Check with the release ID, passed through to the inner
// checker for Usenet payloads so its reads are cached under that ID.
// Implements core.ReleaseHealthChecker.
func (e *Engine) CheckRelease(ctx context.Context, releaseID string, payload []byte) (bool, error) {
	if !IsPayload(payload) {
		if e.inHC == nil {
			return true, nil
		}
		return core.CheckReleaseHealth(ctx, e.inHC, releaseID, payload)
	}
	p, err := DecodePayload(payload)
	if err != nil {
		return false, fmt.Errorf("%w: %v", core.ErrReleaseRejected, err)
	}
	if rec, ok := e.cache.(core.CacheProvenanceRecorder); ok && p.ReleaseID != "" {
		rec.RecordProvenance(core.CacheProvenance{ReleaseID: p.ReleaseID, File: p.Name(), Size: p.Size, Source: p.Release, Origin: payloadOrigin(p), Cause: core.CacheCauseQualityCheck})
	}
	// Health checks have no release id; the payload carries it so the head
	// block lands where Open will look for it.
	f, err := e.acquireFile(ctx, healthKey(p), payload)
	if err != nil {
		return false, err
	}
	defer e.releaseFile(f)
	if core.IsBackgroundCheck(ctx) {
		// Keep budget and cancellation on this request instead of starting a
		// shared durable block fetch with the engine lifetime.
		body, _, served, err := f.rangeGet(ctx, 0, min(f.size-1, 65535), false)
		if err != nil {
			return false, err
		}
		defer body.Close()
		_, err = io.CopyN(io.Discard, body, min(f.size, 65536))
		if err == nil && served.host != "" {
			f.e.recent.record(served.provider, served.host, f.e.now()) // a sample delivered whole counts
		}
		return err == nil, err
	}
	// With the head already cached, a 1-byte range request still proves the
	// link serves this file (Content-Range carries its size), so a check
	// never passes on cached bytes alone.
	f.bmu.Lock()
	_, inFlight := f.flights[0]
	cached := !inFlight && f.presentLocked(0)
	f.bmu.Unlock()
	if cached {
		body, _, _, err := f.rangeGet(ctx, 0, 0, true)
		if err != nil {
			return false, err
		}
		body.Close()
		return true, nil
	}
	// The check waits for block 0 only, but its one request covers the
	// pinned head: the probe and the first media read need the next blocks
	// right after, and on a fresh link each new request costs a CDN first
	// byte (0.3–0.7 s on TorBox, measured on the lab). The rest of the run
	// arrives on the same connection while the resolver finishes.
	if _, err := f.block(ctx, 0, fetchDurable, max(1, pinnedHeadBytes/f.e.block), nil, nil); err != nil {
		return false, err
	}
	return true, nil
}

// healthKey is the file key used without a caller-supplied release id.
func healthKey(p Payload) string {
	if p.ReleaseID != "" {
		return p.ReleaseID
	}
	return "debrid-" + p.Key
}

// acquireFile returns the shared state for a release's file, refreshing
// its link only when the known one is stale.
func (e *Engine) acquireFile(ctx context.Context, releaseID string, payload []byte) (*remoteFile, error) {
	p, err := DecodePayload(payload)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", core.ErrReleaseRejected, err)
	}
	if !p.IsDirect() && !p.IsPluginProvider() && !config.DebridKindAllowed(p.Kind) {
		return nil, fmt.Errorf("debrid: provider kind %q is disabled by operator policy: %w", p.Kind, core.ErrSourceUnavailable)
	}
	if p.Target != nil && p.Path != "" && (!fileIdentityMatches(File{Path: p.Path}, p.Target) || !chosenFileMatchesTarget(p.Path, p.Target)) {
		return nil, fmt.Errorf("debrid: payload file %q does not match target episode: %w", p.Path, core.ErrReleaseRejected)
	}
	e.svc.reusePlayTrial(ctx, p)
	if releaseID == "" {
		releaseID = healthKey(p)
	}
	e.mu.Lock()
	e.trimLocked()
	f := e.files[releaseID]
	if f == nil || f.tag != p.fileTag() {
		if f != nil && f.refs <= 0 {
			f.cancel()
		}
		f = e.newFile(releaseID, p)
		e.files[releaseID] = f
	} else {
		f.adopt(p)
		f.mu.Lock()
		f.closed = false // still inside e.mu: the revive is atomic to every f.mu observer, not merely ordered after it
		f.mu.Unlock()
	}
	f.refs++
	first := f.refs == 1
	f.lastUsed = e.now()
	e.mu.Unlock()
	if first {
		e.kickLeases()
	}
	if _, _, err := f.link(ctx, false); err != nil {
		e.releaseFile(f)
		return nil, err
	}
	return f, nil
}

func (e *Engine) releaseFile(f *remoteFile) {
	e.mu.Lock()
	f.refs--
	f.lastUsed = e.now()
	idle := f.refs <= 0
	// A file replaced while in use (its payload named another file) is no
	// longer in e.files, so trimming never reaches it: end it here.
	replaced := idle && e.files[f.id] != f
	var hunt context.CancelFunc
	if idle {
		// The transition completes inside e.mu: acquireFile revives files
		// under the same lock, so a concurrent reopen can neither slip a
		// closed stamp onto the revived file nor dodge it.
		f.mu.Lock()
		f.closed = true // stream close ends background hunts before trim cancels f.ctx
		if f.pl.noCache {
			f.pl.URL = ""
		}
		hunt = f.huntCancel
		f.huntCancel = nil
		f.mu.Unlock()
	}
	e.mu.Unlock()
	if hunt != nil {
		hunt() // an in-flight exploration dies at the stream's end, not just its adoption
	}
	if replaced {
		f.dropMemory()
		f.cancel()
	}
	if idle {
		e.kickLeases()
	}
}

// trimLocked forgets files idle for a while (their blocks stay on disk).
func (e *Engine) trimLocked() {
	now := e.now()
	for id, f := range e.files {
		if f.refs <= 0 && now.Sub(f.lastUsed) > idleFileTTL {
			f.dropMemory()
			f.cancel()
			delete(e.files, id)
		}
	}
}

// ---------------------------------------------------------------------------
// Shared per-file state.

type fetchMode int

const (
	fetchUrgent    fetchMode = iota // a reader is waiting: hedged, may use every connection
	fetchReadAhead                  // speculative; cancelled by seeks
	fetchPrefetch                   // background warm-up; disk only
	fetchDurable                    // urgent, but published only once on disk (health checks)
	fetchMetadata                   // container index/metadata reads: single-conn, no hedge
)

func (m fetchMode) String() string {
	switch m {
	case fetchUrgent:
		return "demand"
	case fetchReadAhead:
		return "read-ahead"
	case fetchPrefetch:
		return "prefetch"
	case fetchDurable:
		return "health-check"
	case fetchMetadata:
		return "metadata"
	}
	return "unknown"
}

type blockFlight struct {
	done    chan struct{}
	data    []byte
	err     error
	mode    fetchMode
	first   int64        // run start; urgent readers steal later blocks of a prefetch run
	demand  *atomic.Bool // shared by the run: a viewer joined its queued range
	capWait *capWaitRecord
}

type remoteFile struct {
	analysis analysisCounters
	e        *Engine
	id       string
	tag      [8]byte
	size     int64
	nblocks  int64
	ctx      context.Context
	cancel   context.CancelFunc

	// guarded by Engine.mu
	refs     int
	lastUsed time.Time

	linkMu         sync.Mutex // serializes refreshes
	mu             sync.Mutex
	pl             Payload
	gen            int
	linkFails      int                  // link generations that failed in a row
	failedGen      int                  // last generation counted in linkFails (-1 = none)
	replayAt       time.Time            // replay probes have their own pacing, independent of API backoff
	edgeProbeAfter map[string]time.Time // failed probes are specific to this file and signed URL
	// Degraded-route state: a replay adopted on degraded evidence rides
	// a route whose flow is unproven, and discovery is the bounded hunt
	// for a route that proves it, under these guards by f.mu.
	routeDegraded   bool               // the current route earned only probeDegraded evidence
	discoverLeft    int                // discovery waves this degraded route may still ask for
	discovering     bool               // single flight: a kick while a wave runs never queues
	discovered      map[string]bool    // candidates this exploration already probed, so waves progress explicitly
	closed          bool               // stream released; background hunts end at it even before trim cancels f.ctx
	huntCancel      context.CancelFunc // ends an in-flight discovery exploration at a lifecycle transition; nil when none runs
	huntSeq         int64              // identity of the registered flight, so only it may retire its own handle
	degradedFrom    string             // the host the degraded route replaced; the hunt excludes it like a replay wave does
	replayURL       string             // a newly signed link may be probed immediately
	edgeCursorKey   string             // provider whose candidates were last probed for this file
	edgeCursorHost  string             // last actual probe; next wave starts after this host
	rerouteAt       time.Time          // next link-regeneration wave allowed after a host failure
	rerouteSem      chan struct{}      // one reroute wave at a time; waiters reuse its result
	mediaHealthyKey string             // a shared cooldown must not interrupt another healthy file
	mediaPauseKey   string
	mediaPause      mediaPause

	bmu          sync.Mutex
	flights      map[int64]*blockFlight
	mem          *lru.Cache[int64, []byte]
	edges        map[int64][]byte // bounded head/tail, retained independently of streaming LRU
	stored       map[int64]bool
	tput         float64           // bytes/s EWMA
	ttfbs        [32]time.Duration // bounded recent successful range TTFBs
	ttfbNext     uint64
	runCount     int          // scheduled runs, including admission waits; guarded by bmu
	playback     atomic.Int64 // live source handles that have served foreground reads
	bitrateFloor atomic.Int64 // peak media bytes/s, supplied by playback after probing

	conns       chan struct{} // all requests
	raSlots     chan struct{} // ordinary read-ahead and prefetch reserve an urgent connection
	sustainSlot chan struct{} // playback alone may borrow the reserved connection

	// yieldSig is closed when an urgent seek is in flight so prefetch and
	// read-ahead abandon their connections instead of filling toward the
	// new offset. Recreated when the last urgent seek ends.
	urgentMu   sync.Mutex
	urgentWait int
	yieldSig   chan struct{}
}

func (e *Engine) newFile(id string, p Payload) *remoteFile {
	_, conns, _ := e.tuning()
	size := p.streamSize()
	f := &remoteFile{e: e, id: id, tag: p.fileTag(), size: size, pl: p,
		flights: map[int64]*blockFlight{}, mem: lru.New(lru.Options[int64, []byte]{MaxEntries: memBlocksPerFile}), stored: map[int64]bool{}, failedGen: -1,
		conns: make(chan struct{}, conns), raSlots: make(chan struct{}, max(1, conns-1)),
		sustainSlot: make(chan struct{}, 1), yieldSig: make(chan struct{}), rerouteSem: make(chan struct{}, 1)}
	f.nblocks = (size + e.block - 1) / e.block
	f.ctx, f.cancel = context.WithCancel(e.ctx)
	return f
}

func (f *remoteFile) beginUrgentSeek() {
	f.urgentMu.Lock()
	f.urgentWait++
	if f.urgentWait == 1 {
		close(f.yieldSig)
	}
	f.urgentMu.Unlock()
}

func (f *remoteFile) endUrgentSeek() {
	f.urgentMu.Lock()
	f.urgentWait--
	if f.urgentWait == 0 {
		f.yieldSig = make(chan struct{})
	}
	f.urgentMu.Unlock()
}

// yieldCtx is cancelled when an urgent seek arrives so a prefetch or
// read-ahead range GET drops its connection instead of blocking it.
func (f *remoteFile) yieldCtx(parent context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	f.urgentMu.Lock()
	wait, sig := f.urgentWait, f.yieldSig
	f.urgentMu.Unlock()
	if wait > 0 {
		cancel()
		return ctx, cancel
	}
	go func() {
		select {
		case <-sig:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

// adopt takes a fresher link from a payload handed in by a caller.
// endHuntLocked detaches the file's in-flight discovery exploration; the
// caller holds f.mu and invokes the result, if non-nil, after unlocking.
// Generation replacement retires the old hunt whichever path produced it.
// freshVisit snapshots the exploration's visited set, minting the map on
// first use so waves progress explicitly.
func (f *remoteFile) freshVisit() map[string]bool {
	if f.discovered == nil {
		f.discovered = make(map[string]bool)
	}
	return f.discovered
}

func (f *remoteFile) endHuntLocked() context.CancelFunc {
	hunt := f.huntCancel
	f.huntCancel = nil
	f.huntSeq++ // a retired flight can never retire the handle, and neither can a stale one
	return hunt
}

func (f *remoteFile) adopt(p Payload) {
	f.mu.Lock()
	var hunt context.CancelFunc
	if p.URL != "" && p.Expires.After(f.pl.Expires) {
		hunt = f.endHuntLocked()
		// The newer link may come from another provider or a re-added
		// torrent: take its identity with it, so refreshes and timings go
		// to the right place.
		f.pl.URL, f.pl.Expires, f.pl.RefreshAt, f.pl.noCache = p.URL, p.Expires, p.RefreshAt, p.noCache
		f.pl.Provider, f.pl.Kind, f.pl.TorrentID, f.pl.FileID, f.pl.Link, f.pl.Zip = p.Provider, p.Kind, p.TorrentID, p.FileID, p.Link, p.Zip
		f.pl.OnReplayEdge = p.OnReplayEdge // a provider link arrives unmarked; a resumed replay stays marked
		f.routeDegraded = false            // the provider's new route answers for itself; any old hunt is moot
		f.gen++
	} else {
		hunt = nil
	}
	f.mu.Unlock()
	if hunt != nil {
		hunt()
	}
}

func (f *remoteFile) name() string { p, _ := f.payload(); return p.Name() }

func (f *remoteFile) payload() (Payload, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pl, f.gen
}

// link returns the file's current link as one snapshot (its URL, provider
// account and replay marker travel together), refreshing when the current
// one is stale or (force) failed at generation gen.
func (f *remoteFile) link(ctx context.Context, force bool, gen ...int) (Payload, int, error) {
	p, g := f.payload()
	if !force && f.e.svc.fresh(p) {
		return p, g, nil
	}
	f.linkMu.Lock()
	defer f.linkMu.Unlock()
	p, g = f.payload()
	if force && len(gen) > 0 && g != gen[0] {
		return p, g, nil // someone else already refreshed
	}
	if !force && f.e.svc.fresh(p) {
		return p, g, nil
	}
	out, err := f.e.svc.Refresh(ctx, p, force)
	if err != nil {
		f.e.stats.errors.Add(1)
		return Payload{}, g, err
	}
	f.e.stats.refreshes.Add(1)
	f.mu.Lock()
	if !f.pl.sameStreamEncoding(out) || out.streamSize() != f.size {
		f.mu.Unlock()
		return Payload{}, g, fmt.Errorf("debrid: %s changed size: %w", p.Name(), core.ErrArticleCorrupt)
	}
	moved := out.TorrentID != p.TorrentID || out.Provider != p.Provider
	f.pl = out
	f.routeDegraded = false // a freshly minted link answers for its own route
	f.gen++
	g = f.gen
	hunt := f.endHuntLocked()
	f.mu.Unlock()
	if hunt != nil {
		hunt() // a hunt on the refreshed generation's behalf ended with it; parked probes die at once
	}
	if moved {
		f.e.kickLeases() // lease the torrent the file now streams from
	}
	return out, g, nil
}

// moveFromHost changes provider without regenerating links on the blocked host.
func (f *remoteFile) moveFromHost(ctx context.Context, gen int) bool {
	f.linkMu.Lock()
	defer f.linkMu.Unlock()
	p, current := f.payload()
	if current != gen {
		return true
	}
	if p.IsDirect() || p.IsPluginProvider() || p.isCompressedZip() {
		return false
	}
	out, err := f.e.svc.alternateProvider(ctx, p)
	if err != nil || !p.sameStreamEncoding(out) || out.streamSize() != f.size {
		return false
	}
	f.mu.Lock()
	f.pl = out
	f.routeDegraded = false // another provider's route answers for itself
	f.gen++
	hunt := f.endHuntLocked()
	f.mu.Unlock()
	if hunt != nil {
		hunt() // the old provider's hunt has no work left on this provider's evidence
	}
	f.e.kickLeases()
	return true
}

// Rerouting a link whose CDN node stopped answering (issue #396).
const (
	rerouteLinks    = 3                // fresh links one wave asks for before trying another provider
	rerouteBudget   = 10 * time.Second // bounds one wave: API calls and the alternate provider
	rerouteSpacing  = 5 * time.Second  // between waves that found a live node
	rerouteCooldown = 20 * time.Second // after a wave that found none
	// routeDiscoveryWaves bounds the hunt for a flowing route after a
	// degraded adoption: each hunt wave is a normal probe wave (cap and
	// budget) that visits each candidate at most once, so exploration
	// per generation is bounded by cap × waves, never by the ledger.
	// Refresh and replay pacing bound how often a fresh hunt may start.
	routeDiscoveryWaves = 4
)

// reroute first tries the existing signed link on another approved edge.
// Replay and provider API refresh have independent budgets and pacing:
// an unresponsive API or a sticky routing answer must not suppress replay.
// Readers share one wave. A changed URL can be probed immediately, while
// identical failed probes and API waves remain bounded separately.
func (f *remoteFile) reroute(ctx context.Context, failed string, gen int, start int64) bool {
	if f.e.svc == nil || f.e.backoff == nil {
		return false
	}
	failedAddr := dialAddr(failed)
	usable := func(u string) bool {
		return u != "" && dialAddr(u) != failedAddr && !f.e.backoff.down(urlHost(u))
	}
	select {
	case f.rerouteSem <- struct{}{}:
	case <-ctx.Done():
		return false
	}
	defer func() { <-f.rerouteSem }()
	if ctx.Err() != nil {
		return false
	}
	if p, g := f.payload(); g != gen && usable(p.URL) {
		return true
	}
	replay := func() bool {
		p, _ := f.payload()
		f.mu.Lock()
		replayKey := p.Provider + "|" + p.URL
		due := replayKey != f.replayURL || !f.e.now().Before(f.replayAt)
		if due {
			f.replayURL = replayKey
			f.replayAt = f.e.now().Add(rerouteSpacing)
		}
		f.mu.Unlock()
		if !due || ctx.Err() != nil {
			return false
		}
		rctx, cancel := context.WithTimeout(ctx, rerouteBudget)
		moved, replayed := f.resumeOnAnotherEdge(rctx, failed, usable, start)
		cancel()
		if replayed {
			f.mu.Lock()
			f.replayURL = ""
			f.replayAt = time.Time{}
			f.mu.Unlock()
			np, _ := f.payload()
			f.e.log.Info("debrid media link replayed on an approved edge", "release", f.id,
				"failedHost", urlHost(failed), "host", urlHost(np.URL))
		}
		return moved
	}
	// This is deliberately above the API cooldown, with its own context.
	if replay() {
		return true
	}
	f.mu.Lock()
	apiDue := !f.e.now().Before(f.rerouteAt)
	f.mu.Unlock()
	if !apiDue || ctx.Err() != nil {
		return false
	}
	wctx, cancel := context.WithTimeout(ctx, rerouteBudget)
	p, _ := f.payload()
	moved := false
	for i := 1; i <= rerouteLinks && !moved; i++ {
		lp, g, err := f.link(wctx, true, gen)
		if err != nil {
			f.e.log.Warn("debrid link refresh after media host failure failed", "release", f.id,
				"provider", p.Provider, "failedHost", urlHost(failed), "err", sanitize(err))
			break
		}
		gen = g
		u := lp.URL
		moved = usable(u)
		f.e.log.Info("debrid link refreshed after media host failure", "release", f.id, "provider", p.Provider,
			"failedHost", urlHost(failed), "host", urlHost(u), "attempt", i, "newHost", moved)
	}
	if !moved && wctx.Err() == nil && f.moveFromHost(wctx, gen) {
		np, _ := f.payload()
		if moved = usable(np.URL); moved {
			f.e.log.Info("debrid release moved off a failed media host", "release", f.id,
				"failedHost", urlHost(failed), "provider", np.Provider, "host", urlHost(np.URL))
		}
	}
	cancel()
	// A refresh may have supplied a new token on the same pinned host.
	// Probe it with the replay budget, never with the exhausted API budget.
	if !moved {
		moved = replay()
	}
	wait := rerouteSpacing
	if !moved {
		wait = rerouteCooldown
		f.e.log.Warn("debrid media host failed and no other route was found", "release", f.id,
			"provider", p.Provider, "host", urlHost(failed), "retryAfter", wait)
	}
	f.mu.Lock()
	f.rerouteAt = f.e.now().Add(wait)
	f.mu.Unlock()
	return moved
}

// kickDiscovery starts one bounded hunt for a flowing route if the file
// rides a degraded one and no hunt is already in flight. Delivered blocks
// are the metronome because a slow-but-answering route never trips the
// zero-byte stall detector: without this, a healthy edge behind a fully
// dribbled set would stay unfound while the degraded route kept playing.
// The kick never queues: one flight at a time, no-op when settled.
func (f *remoteFile) kickDiscovery() {
	f.mu.Lock()
	now := f.e.now()
	if f.closed || !f.routeDegraded || f.discoverLeft <= 0 || f.discovering || now.Before(f.replayAt) {
		f.mu.Unlock()
		return
	}
	// The hunt paces on replay's stamp: block completions may drive at most
	// one wave per rerouteSpacing, never a drumbeat; a replay gated behind a
	// hunt wave waits, as it does behind any recent wave.
	f.replayAt = now.Add(rerouteSpacing)
	f.discovering = true
	// An exploration is cancellable at the next lifecycle transition: stream
	// close and adopt end the old hunt actively, not merely its adoption.
	hctx, cancel := context.WithCancel(f.ctx)
	f.huntCancel = cancel
	seq := f.huntSeq
	f.huntSeq++
	baseGen := f.gen // the degraded generation this hunt serves; the replacement payload is not its business
	f.mu.Unlock()
	go f.discoverStrictRoute(hctx, cancel, seq, baseGen)
}

// discoverStrictRoute probes for a route that FLOWS, away from the
// delivery path: block reads never wait on it. The flight is one probe
// wave (the replay wave's cap and budget, shared sem, explicit visited
// set) under the file's own context, so stream close, engine close and
// the wave's own deadline all cancel it, and its adoption is guarded by
// the same snapshot re-check a replay adoption uses. Only an approved
// candidate is adopted here: a hunt that dribbles settles the degraded
// route one wave poorer, and after routeDiscoveryWaves such waves the
// degradation settles until some real failure reroutes the file.
func (f *remoteFile) discoverStrictRoute(hctx context.Context, cancel context.CancelFunc, seq int64, baseGen int) {
	defer cancel()
	defer func() {
		f.mu.Lock()
		f.discovering = false
		if seq == f.huntSeq-1 {
			f.huntCancel = nil // only the newest flight may retire the handle; a stolen one stays armed
		}
		f.mu.Unlock()
	}()
	select {
	case f.rerouteSem <- struct{}{}:
	case <-hctx.Done():
		return
	default: // a wave already owns the slot; this beat is not queued
		return
	}
	defer func() { <-f.rerouteSem }()
	f.mu.Lock()
	gen, visit, from, dead := f.gen, f.freshVisit(), f.degradedFrom, f.closed
	f.mu.Unlock()
	if dead || gen != baseGen {
		return // ended between kick and slot: every generation-replacement path cancels, and this check catches any that ever forget to
	}
	wctx, waveCancel := context.WithTimeout(hctx, rerouteBudget)
	defer waveCancel()
	p, _ := f.payload()
	failed := from
	if failed == "" {
		failed = p.URL
	}
	failedAddr := dialAddr(failed)
	usable := func(u string) bool {
		return u != "" && dialAddr(u) != failedAddr && !f.e.backoff.down(urlHost(u))
	}
	moved, replayed := f.rerouteWave(wctx, failed, usable, 0, visit)
	if replayed {
		return // promoted on flow proof; the degraded state ended in the wave
	}
	if moved { // another route won under us and owns the file's evidence now
		return
	}
	if f.ctx.Err() != nil || hctx.Err() != nil {
		return // closed, adopted-over or closing: settle nothing, spend nothing
	}
	f.mu.Lock()
	if f.routeDegraded && f.gen == gen {
		f.discoverLeft--
	}
	f.mu.Unlock()
}

func (f *remoteFile) blockLen(idx int64) int64 {
	if idx == f.nblocks-1 {
		return f.size - idx*f.e.block
	}
	return f.e.block
}

func (f *remoteFile) memGetLocked(idx int64) []byte {
	if data := f.edges[idx]; data != nil {
		return data
	}
	data, _ := f.mem.Get(idx)
	return data
}

func (f *remoteFile) memPutLocked(idx int64, data []byte) {
	// Cache only completed blocks. Failed/cancelled flights never publish here.
	// The remoteFile key and tag bind these bytes to one release and file.
	start := idx * f.e.block
	if start < pinnedHeadBytes || start >= max(pinnedHeadBytes, f.size-pinnedTailBytes) {
		if f.edges == nil {
			f.edges = make(map[int64][]byte)
		}
		f.edges[idx] = data
		return
	}
	f.mem.Add(idx, data)
}

func (f *remoteFile) dropMemory() {
	f.bmu.Lock()
	f.mem.Clear()
	f.edges = nil
	f.bmu.Unlock()
}

// present reports whether a block needs no fetch.
func (f *remoteFile) presentLocked(idx int64) bool {
	if f.edges[idx] != nil || f.mem.Contains(idx) {
		return true
	}
	if _, ok := f.flights[idx]; ok {
		return true
	}
	// The segment cache evicts on its own, so a block stored earlier may be
	// gone: ask the cache when it can say.
	return f.presentOnDiskLocked(idx)
}

// presentOnDiskLocked reports a block the segment cache still holds.
func (f *remoteFile) presentOnDiskLocked(idx int64) bool {
	if h, ok := f.e.cache.(core.SegmentPresence); ok {
		if h.Has(f.id, int(idx)) {
			f.stored[idx] = true
			return true
		}
		delete(f.stored, idx)
		return false
	}
	return f.stored[idx]
}

func (f *remoteFile) diskGet(idx int64) ([]byte, bool) {
	if f.e.cache == nil {
		return nil, false
	}
	raw, ok := f.e.cache.Get(f.id, int(idx))
	if !ok || int64(len(raw)) != 8+f.blockLen(idx) || !bytes.Equal(raw[:8], f.tag[:]) {
		// Evicted, or another file's block: not present for this file.
		f.bmu.Lock()
		delete(f.stored, idx)
		f.bmu.Unlock()
		return nil, false
	}
	return raw[8:], true
}

// segmentPeeker is the segment cache's cheap presence check
// (segcache.Cache.Peek): header and payload prefix only.
type segmentPeeker interface {
	Peek(releaseID string, segment, n int) ([]byte, int64, bool)
}

// diskHas reports whether this file's block idx is on disk, checking its
// size and file tag without reading the block. Preload verification uses
// it; diskGet read and checksummed every shelved block on each pass.
func (f *remoteFile) diskHas(idx int64) bool {
	if f.e.cache == nil {
		return false
	}
	p, ok := f.e.cache.(segmentPeeker)
	if !ok {
		_, ok = f.diskGet(idx)
		return ok
	}
	prefix, size, ok := p.Peek(f.id, int(idx), 8)
	if !ok || size != 8+f.blockLen(idx) || !bytes.Equal(prefix, f.tag[:]) {
		f.bmu.Lock()
		delete(f.stored, idx)
		f.bmu.Unlock()
		return false
	}
	return true
}

func (f *remoteFile) diskPut(idx int64, data []byte) {
	if f.e.cache == nil {
		return
	}
	buf := make([]byte, 8+len(data))
	copy(buf, f.tag[:])
	copy(buf[8:], data)
	if err := f.e.cache.Put(f.id, int(idx), buf); err == nil {
		f.bmu.Lock()
		f.stored[idx] = true
		f.bmu.Unlock()
	}
}

// block returns one block, fetching a run of up to runBlocks starting at
// it when it is neither in memory, on disk nor in flight. runCtx scopes a
// read-ahead run (nil = the file's lifetime).
func (f *remoteFile) block(ctx context.Context, idx int64, mode fetchMode, runBlocks int64, runCtx context.Context, initial *blockFlight) ([]byte, error) {
	if idx < 0 || idx >= f.nblocks {
		return nil, io.EOF
	}
	for attempt := 0; attempt < 3; attempt++ {
		f.bmu.Lock()
		if d := f.memGetLocked(idx); d != nil {
			f.bmu.Unlock()
			f.e.stats.memHits.Add(1)
			return d, nil
		}
		current := f.flights[idx]
		fl := current
		if initial != nil {
			// A foreground flight can finish and retire before read-ahead
			// returns. Observe its result instead of starting a second run.
			fl, initial = initial, nil
		}
		if fl != nil && fl == current && mode == fetchUrgent && fl.mode == fetchPrefetch && fl.first < idx {
			// Playback read-ahead is joined even at a later block: stealing
			// its tail duplicates bytes and strands its warm connection.
			// A prefetch run started earlier in the file has
			// claimed this block but has not reached it. Waiting would
			// fill sequentially up to the offset. Steal this block and
			// the unread tail so the urgent GET can cover a full window.
			select {
			case <-fl.done:
			default:
				runFirst := fl.first
				for i := idx; i < f.nblocks; i++ {
					of := f.flights[i]
					if of == nil || of.first != runFirst || of.mode == fetchUrgent {
						break
					}
					delete(f.flights, i)
				}
				fl = nil
			}
		}
		f.bmu.Unlock()
		if fl == nil {
			if d, ok := f.diskGet(idx); ok {
				f.e.stats.diskHits.Add(1)
				if mode != fetchPrefetch {
					f.bmu.Lock()
					f.memPutLocked(idx, d)
					f.bmu.Unlock()
				}
				return d, nil
			}
			if runCtx == nil {
				if isAnalysisRead(ctx) || mode == fetchPrefetch || mode == fetchMetadata {
					runCtx = ctx
				} else {
					runCtx = f.ctx
				}
			}
			run := inheritReadPriority(runCtx, ctx)
			fl, _ = f.startRun(withAccountSample(run, ctx), idx, runBlocks, mode, false)
		}
		if fl.demand != nil && mode == fetchUrgent && callerUrgent(ctx) {
			f.promoteDemand(fl)
		}
		select {
		case <-fl.done:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if fl.err == nil {
			if read, _ := ctx.Value(capResponseKey{}).(*capResponseRead); read != nil {
				read.measurement.FirstUpstream(fl.capWait.since(read.began))
			}
			return fl.data, nil
		}
		if !errors.Is(fl.err, errRunCancelled) {
			return nil, fl.err
		}
		if runCtx != nil && runCtx.Err() != nil {
			return nil, runCtx.Err()
		}
		if mode != fetchUrgent {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return nil, errRunCancelled
		}
		mode = fetchUrgent
	}
	return nil, fmt.Errorf("debrid: block %d: %w", idx, core.ErrSourceUnavailable)
}

// startRun registers flights for a run of missing blocks starting at idx
// and fetches them with one range request. It returns idx's flight and
// whether this call started the run. slotHeld means the caller already
// holds a read-ahead slot for the run (released when it ends).
func (f *remoteFile) startRun(ctx context.Context, idx, n int64, mode fetchMode, slotHeld bool) (*blockFlight, bool) {
	f.bmu.Lock()
	if fl := f.flights[idx]; fl != nil {
		f.bmu.Unlock()
		return fl, false
	}
	runs, _ := ctx.Value(seekRunsKey{}).(*seekRuns)
	if !runs.register() {
		f.bmu.Unlock()
		fl := &blockFlight{done: make(chan struct{}), err: errRunCancelled}
		close(fl.done)
		return fl, false
	}
	var fls []*blockFlight
	demand := new(atomic.Bool)
	capWait := new(capWaitRecord)
	for i := idx; i < idx+max(n, 1) && i < f.nblocks; i++ {
		if i > idx && f.presentLocked(i) {
			break
		}
		fl := &blockFlight{done: make(chan struct{}), mode: mode, first: idx, demand: demand, capWait: capWait}
		f.flights[i] = fl
		fls = append(fls, fl)
	}
	f.runCount++
	f.bmu.Unlock()
	go func() {
		defer runs.finish()
		defer func() {
			f.bmu.Lock()
			f.runCount--
			f.bmu.Unlock()
		}()
		f.fetchRun(ctx, idx, fls, mode, slotHeld)
	}()
	return fls[0], true
}

func (f *remoteFile) promoteDemand(fl *blockFlight) {
	if fl.demand.CompareAndSwap(false, true) {
		f.e.limit.wake()
	}
}

func (f *remoteFile) finish(idx int64, fl *blockFlight, data []byte, err error, mode fetchMode) {
	f.bmu.Lock()
	if err == nil && mode != fetchPrefetch {
		f.memPutLocked(idx, data)
	}
	if f.flights[idx] == fl {
		delete(f.flights, idx)
	}
	f.bmu.Unlock()
	if err == nil {
		f.kickDiscovery() // a delivered block is the only metronome a degraded route has
	}
	fl.data, fl.err = data, err
	close(fl.done)
}

// fetchRun reads blocks [first, first+len(fls)) with one range request,
// publishing each block as soon as its bytes arrive.
func (f *remoteFile) fetchRun(ctx context.Context, first int64, fls []*blockFlight, mode fetchMode, slotHeld bool) {
	ctx = context.WithValue(ctx, capWaitKey{}, fls[0].capWait)
	// Only non-warm background responses may drain a short remainder.
	// Startup warming keeps ahead GETs through seek-wide cancellation, but
	// its window and host-slot preemption cancel obsolete GETs immediately.
	// Optional warm-window geometry is needed only for an active warm read.
	// Cancelled runs must retire their flights without touching source I/O.
	if mode == fetchPrefetch && core.HasWarmReadWindow(ctx) && ctx.Err() == nil {
		var retire context.CancelFunc
		ctx, retire = core.WarmReadContext(ctx, min((first+int64(len(fls)))*f.e.block, f.size))
		defer retire()
	}
	var preempt context.CancelFunc
	if mode == fetchReadAhead || mode == fetchPrefetch {
		var stop context.CancelFunc
		ctx, stop = context.WithCancel(ctx)
		defer stop()
		preempt = stop
	}
	reqCtx, httpCtx := ctx, ctx
	var remaining atomic.Int64
	remaining.Store(-1)
	if mode == fetchUrgent || ((mode == fetchReadAhead || mode == fetchPrefetch) && !core.HasWarmReadWindow(ctx)) {
		var cancelHTTP context.CancelFunc
		if mode != fetchUrgent {
			var stop context.CancelFunc
			reqCtx, stop = f.yieldCtx(ctx)
			defer stop()
		}
		httpCtx, cancelHTTP = context.WithCancel(context.WithoutCancel(ctx))
		if preempt != nil {
			stopRun := preempt
			preempt = func() { stopRun(); cancelHTTP() }
		}
		finished := make(chan struct{})
		defer cancelHTTP()
		defer close(finished)
		go f.keepWarmOnYield(reqCtx, finished, &remaining, mode, cancelHTTP)
	}
	httpCtx = context.WithValue(httpCtx, fetchModeKey{}, mode)
	httpCtx = context.WithValue(httpCtx, playheadDemandKey{}, fls[0].demand)
	if preempt != nil {
		httpCtx = context.WithValue(httpCtx, fetchPreemptKey{}, preempt)
	}
	i := 0
	fail := func(err error) {
		if reqCtx.Err() != nil {
			err = errRunCancelled // the run was abandoned; waiters fetch again
		}
		// Retire the entire failed tail before waking any reader. A caller
		// can immediately retry its first block; publishing failures one
		// block at a time lets that retry join later stale flights.
		f.bmu.Lock()
		for j := i; j < len(fls); j++ {
			idx := first + int64(j)
			if f.flights[idx] == fls[j] {
				delete(f.flights, idx)
			}
		}
		f.bmu.Unlock()
		for ; i < len(fls); i++ {
			fls[i].err = err
			close(fls[i].done)
		}
	}
	if slotHeld {
		slot := f.raSlots
		if extra, _ := ctx.Value(sustainSlotKey{}).(bool); extra {
			slot = f.sustainSlot
		}
		defer func() { <-slot }()
	}
	if err := reqCtx.Err(); err != nil {
		fail(err)
		return
	}
	if !slotHeld && (mode == fetchReadAhead || mode == fetchPrefetch || mode == fetchMetadata) {
		select {
		case f.raSlots <- struct{}{}:
			defer func() { <-f.raSlots }()
		case <-reqCtx.Done():
			fail(reqCtx.Err())
			return
		}
	}
	defer func() {
		origin := core.SourceReadOrigin(ctx)
		f.e.log.Debug("debrid source run ended", "release", f.id, "origin", origin.Component, "reason", origin.Reason, "mode", mode.String(), "offset", first*f.e.block, "cancelled", ctx.Err() != nil || reqCtx.Err() != nil)
	}()
	start := first * f.e.block
	end := min((first+int64(len(fls)))*f.e.block, f.size) - 1
	began := f.e.now()
	body, tm, served, err := f.rangeGet(httpCtx, start, end, mode == fetchUrgent || mode == fetchDurable)
	if err == nil {
		remaining.Store(end + 1 - start)
	}
	if err == nil && isAnalysisRead(reqCtx) {
		body = &analysisBody{ReadCloser: body, counters: &f.analysis, totals: &f.e.svc.analysisTotals, ctx: reqCtx}
	}
	if err != nil {
		if ctx.Err() == nil && reqCtx.Err() == nil {
			f.e.log.Warn("debrid range failed", "release", f.id, "offset", start, "origin", core.SourceReadOrigin(ctx).Component, "reason", core.SourceReadOrigin(ctx).Reason, "mode", mode.String(), "err", sanitize(err))
		}
		fail(err)
		return
	}
	defer func() {
		if body != nil {
			body.Close()
		}
	}()
	f.bmu.Lock()
	f.ttfbs[f.ttfbNext%uint64(len(f.ttfbs))] = tm.ttfb
	f.ttfbNext++
	f.bmu.Unlock()
	var got int64
	bodyRetries := 0
	accountSample, _ := ctx.Value(accountSampleKey{}).(bool)
	measureAccount := accountSample && served.provider != "" && end+1-start >= minAccountSampleBytes &&
		(mode == fetchUrgent || mode == fetchReadAhead) && f.playback.Load() > 0
	var bodyElapsed time.Duration
	for ; i < len(fls); i++ {
		idx := first + int64(i)
		buf := make([]byte, f.blockLen(idx))
		for {
			if measureAccount && bodyRetries == 0 {
				dst := buf
				if i == 0 {
					// The first byte may already be buffered by the hedge.
					// Either way, exclude the wait for it from the sample.
					_, err = io.ReadFull(body, dst[:1])
					if err == nil {
						dst = dst[1:]
					}
				}
				if err == nil {
					readAt := f.e.now()
					_, err = io.ReadFull(body, dst)
					bodyElapsed += f.e.now().Sub(readAt)
				}
			} else {
				_, err = io.ReadFull(body, buf)
			}
			if err == nil || reqCtx.Err() != nil || bodyRetries >= maxRangeAttempts-1 || errors.Is(err, errFirstByteStalled) {
				// A first byte that outlasted the plugin first-byte wait used the
				// retry budget already; asking again would hold for it again.
				break
			}
			// Headers and the first byte can succeed before the CDN drops
			// the body. Keep completed blocks; refetch the incomplete block
			// from its exact offset instead of replacing the whole release.
			body.Close()
			bodyRetries++
			if isConnReset(err) {
				p, _ := f.payload()
				f.e.reduceHostCap(p.URL)
			}
			f.e.log.Warn("debrid body interrupted; retrying same file", "release", f.id,
				"offset", idx*f.e.block, "attempt", bodyRetries, "err", sanitize(err))
			p, gen := f.payload()
			if errors.Is(err, errBodyStalled) && served.host != "" &&
				!p.IsDirect() && !p.IsPluginProvider() &&
				served.provider == p.Provider && served.host == urlHost(p.URL) {
				// Valid headers do not prove that this host can deliver a block.
				// Route a stalled body through the same bounded recovery as a
				// failed connection, preserving the first incomplete offset.
				f.reroute(reqCtx, p.URL, gen, idx*f.e.block)
			} else if bodyRetries == 1 {
				f.moveFromHost(reqCtx, gen)
			}
			body, tm, served, err = f.rangeGet(httpCtx, idx*f.e.block, end, mode == fetchUrgent || mode == fetchDurable)
			if err != nil {
				break
			}
		}
		if err != nil {
			if ctx.Err() != nil || reqCtx.Err() != nil {
				err = errRunCancelled
			} else {
				err = fmt.Errorf("debrid: read %s: %w: %w", f.name(), core.ErrSourceUnavailable, sanitize(err))
				f.e.log.Warn("debrid range failed", "release", f.id, "offset", idx*f.e.block, "runOffset", first*f.e.block, "origin", core.SourceReadOrigin(ctx).Component, "reason", core.SourceReadOrigin(ctx).Reason, "mode", mode.String(), "err", err)
			}
			fail(err)
			break
		}
		if served.host != "" {
			// A block this edge delivered whole is evidence it can carry
			// a replay (recentEdges); header-only answers never get here.
			f.e.recent.record(served.provider, served.host, f.e.now())
		}
		got += int64(len(buf))
		remaining.Store(max(0, end+1-(idx*f.e.block+int64(len(buf)))))
		f.e.stats.fetched.Add(1)
		f.e.stats.bytes.Add(int64(len(buf)))
		if pl, _ := f.payload(); pl.Provider != "" {
			f.e.stats.addProviderBytes(pl.Provider, int64(len(buf)))
		}
		if mode == fetchPrefetch || mode == fetchDurable {
			// Publish only once on disk: prefetched blocks skip memory, and
			// a checked head block must outlive the check's handle.
			f.diskPut(idx, buf)
			f.finish(idx, fls[i], buf, nil, mode)
		} else {
			f.finish(idx, fls[i], buf, nil, mode)
			f.diskPut(idx, buf)
		}
	}
	elapsed := f.e.now().Sub(began)
	if got > 0 && elapsed > 0 {
		f.bmu.Lock()
		f.tput = ewma(f.tput, float64(got)/elapsed.Seconds(), f.tput == 0)
		f.bmu.Unlock()
	}
	if err != nil || bodyRetries != 0 || ctx.Err() != nil || reqCtx.Err() != nil || httpCtx.Err() != nil {
		bodyElapsed = 0
	}
	f.e.svc.recordStream(served.provider, tm.connect, tm.ttfb, got, bodyElapsed)
}

// An abandoned background run may finish a small remainder to retain a
// warm connection, but only until foreground admission needs that host.
const (
	minYieldDrainBytes = 1 << 20
	maxYieldDrainBytes = 4 << 20
	yieldDrainWait     = 750 * time.Millisecond
)

type fetchModeKey struct{}
type fetchPreemptKey struct{}

// readPriorityKey carries caller admission through workers detached from a
// request's cancellation. The callback preserves warm-up promotion to Play.
type readPriorityKey struct{}
type playheadDemandKey struct{}
type accountSampleKey struct{}

func withAccountSample(run, caller context.Context) context.Context {
	if !callerUrgent(caller) || core.IsPlaybackProbe(caller) {
		return run
	}
	return context.WithValue(run, accountSampleKey{}, true)
}

func callerUrgent(ctx context.Context) bool {
	if priority, ok := ctx.Value(readPriorityKey{}).(func() bool); ok {
		return priority()
	}
	return !core.SpeculativeIndexerWork(ctx) && !core.IsBackgroundCheck(ctx) && !isAnalysisRead(ctx)
}

func inheritReadPriority(dst, src context.Context) context.Context {
	origin := core.SourceReadOrigin(src)
	dst = core.WithReadOrigin(dst, origin.Component, origin.Reason)
	return context.WithValue(dst, readPriorityKey{}, func() bool { return callerUrgent(src) })
}

// gateUrgent distinguishes playhead/probe reads from speculative ranges.
func gateUrgent(ctx context.Context) bool {
	if demand, _ := ctx.Value(playheadDemandKey{}).(*atomic.Bool); demand != nil && demand.Load() {
		return true
	}
	mode, ok := ctx.Value(fetchModeKey{}).(fetchMode)
	return (!ok || mode == fetchUrgent || mode == fetchDurable || mode == fetchMetadata) && callerUrgent(ctx)
}

func (f *remoteFile) yieldDrainBytes() int64 {
	f.bmu.Lock()
	tput := f.tput
	f.bmu.Unlock()
	return min(int64(maxYieldDrainBytes), max(int64(minYieldDrainBytes), int64(tput/4)))
}

// keepWarmOnYield aborts abandoned foreground ranges immediately. Background
// drains retain their normal cap slot and are preemptible before any new
// foreground request enters even the per-file admission queue.
func (f *remoteFile) keepWarmOnYield(abandoned context.Context, finished <-chan struct{}, remaining *atomic.Int64, mode fetchMode, cancel context.CancelFunc) {
	select {
	case <-abandoned.Done():
	case <-finished:
		return
	}
	if rem := remaining.Load(); mode == fetchUrgent || rem < 0 || rem > f.yieldDrainBytes() || f.ctx.Err() != nil {
		cancel()
		return
	}
	f.urgentMu.Lock()
	sig := f.yieldSig
	seeking := f.urgentWait > 0
	f.urgentMu.Unlock()
	if seeking {
		cancel()
		return
	}
	p, _ := f.payload()
	release, ok := f.e.gate.tryDrain(dialAddr(p.URL), cancel)
	if !ok {
		cancel()
		return
	}
	defer release()
	t := time.NewTimer(yieldDrainWait)
	defer t.Stop()
	select {
	case <-finished:
	case <-t.C:
		cancel()
	case <-sig:
		cancel()
	case <-f.ctx.Done():
		cancel()
	}
}

func (f *remoteFile) isRateLimited() bool {
	p, _ := f.payload()
	return errors.Is(f.checkMediaPause(p.Provider, p.URL), ErrRateLimited)
}

// prefetch warms byte ranges into the cache with bounded concurrency.
func (f *remoteFile) prefetch(ctx context.Context, ranges [][2]int64) error {
	if f.playback.Load() > 0 || f.isRateLimited() {
		return nil
	}
	maxRun, _, _ := f.e.tuning()
	// An overlapping startup run may straddle the first media Range. Bound
	// the retained prefix even when the owner configured very large chunks.
	if core.HasWarmReadWindow(ctx) {
		maxRun = min(maxRun, max(1, int64(8<<20)/f.e.block))
	}

	var wg sync.WaitGroup
	errc := make(chan error, 1)
	for _, r := range ranges {
		if r[1] <= r[0] {
			continue
		}
		for idx := r[0] / f.e.block; idx*f.e.block < r[1] && idx < f.nblocks; {
			f.bmu.Lock()
			present := f.presentLocked(idx)
			f.bmu.Unlock()
			if present {
				idx++
				continue
			}
			n := min(maxRun, (r[1]-idx*f.e.block+f.e.block-1)/f.e.block, f.nblocks-idx)
			wg.Add(1)
			go func(idx, n int64) {
				defer wg.Done()
				// Wait for the whole run, not just its first block.
				for i := idx; i < idx+n; i++ {
					if f.playback.Load() > 0 {
						return // let a running range finish, but start no competing runs
					}
					f.bmu.Lock()
					fl, stored := f.flights[i], f.presentOnDiskLocked(i)
					f.bmu.Unlock()
					if stored {
						continue
					}
					if fl != nil {
						select {
						case <-fl.done:
						case <-ctx.Done():
							select {
							case errc <- ctx.Err():
							default:
							}
							return
						}
						if fl.err == nil {
							continue
						}
					}
					if _, err := f.block(ctx, i, fetchPrefetch, idx+n-i, ctx, nil); err != nil {
						select {
						case errc <- err:
						default:
						}
						return
					}
				}
			}(idx, n)
			idx += n
		}
	}
	wg.Wait()
	select {
	case err := <-errc:
		return err
	default:
		return nil
	}
}

// ---------------------------------------------------------------------------
// HTTP.

type timing struct{ connect, ttfb time.Duration }

// rangeGet requests bytes [start, end] and returns the body positioned at
// start, retrying transient failures and refreshing the link on 401, 403,
// 404, 410 or expiry. Native provider CDN failures are transient;
// provider refresh can confirm core.ErrOriginalLost. Error responses can also
// report core.ErrArticleMissing (a missing file) or core.ErrArticleCorrupt
// (the file is not what the payload describes).
func (f *remoteFile) rangeGet(ctx context.Context, start, end int64, urgent bool) (result io.ReadCloser, measured timing, served servedBy, resultErr error) {
	if _, ok := ctx.Value(fetchModeKey{}).(fetchMode); !ok {
		mode := fetchPrefetch
		if urgent {
			mode = fetchUrgent
		}
		ctx = context.WithValue(ctx, fetchModeKey{}, mode)
	}
	origin := core.SourceReadOrigin(ctx)
	if origin.Component == "" {
		origin = core.ReadOrigin{Component: "debrid", Reason: "source API"}
	}
	mode, _ := ctx.Value(fetchModeKey{}).(fetchMode)
	f.e.log.Debug("debrid source read", "release", f.id, "origin", origin.Component, "reason", origin.Reason, "mode", mode.String(), "offset", start, "end", end)

	if isAnalysisRead(ctx) && f.e.svc != nil {
		totals := &f.e.svc.analysisTotals
		totals.active.Add(1)
		release := func() {}
		defer func() {
			done := func() { release(); totals.active.Add(-1) }
			if resultErr == nil && result != nil {
				result = &analysisActiveBody{ReadCloser: result, done: done}
			} else {
				done()
			}
		}()
		payload, _ := f.payload()
		readCtx, done, err := f.e.svc.beginAnalysisRange(ctx, payload.Provider)
		if err != nil {
			return nil, timing{}, servedBy{}, err
		}
		ctx = readCtx
		release = done
	}
	var lastErr error
	rerouted := false // the previous attempt failed over to another node: no pause
	for attempt := 0; attempt < maxRangeAttempts; attempt++ {
		if isAnalysisRead(ctx) {
			payload, _ := f.payload()
			if f.e.svc == nil {
				return nil, timing{}, servedBy{}, analysisUnavailable()
			}
			if err := f.e.svc.paceAnalysis(ctx, payload.Provider); err != nil {
				return nil, timing{}, servedBy{}, err
			}
		}
		// One snapshot for the whole request: its URL, provider account
		// and replay marker cannot straddle an adopt between two reads.
		snap, gen, err := f.link(ctx, false)
		if err != nil {
			return nil, timing{}, servedBy{}, err
		}
		u := snap.URL
		if attempt == 0 && f.e.backoff != nil && f.e.backoff.down(urlHost(u)) && f.reroute(ctx, u, gen, start) {
			// The link points at a node other requests just found dead.
			if snap, gen, err = f.link(ctx, false); err != nil {
				return nil, timing{}, servedBy{}, err
			}
			u = snap.URL
		}
		payload := snap
		if isAnalysisRead(ctx) {
			if err := f.e.svc.checkAnalysisAccount(payload.Provider); err != nil {
				return nil, timing{}, servedBy{}, err
			}
		}
		if err := f.checkMediaPause(payload.Provider, u); err != nil {
			return nil, timing{}, servedBy{}, err
		}
		if attempt > 0 && !rerouted {
			if err := sleep(ctx, time.Duration(attempt*attempt)*150*time.Millisecond); err != nil {
				return nil, timing{}, servedBy{}, err
			}
		}
		rerouted = false
		var replayRead bool
		// prepare derives the request context from the link it sends:
		// routing, replay marker and, for a short link, its expiry check.
		prepare := func() context.Context {
			rctx := ctx
			// One flag for both lanes: the mark that mints the request with a
			// redirect-refusing client also decides who answers its 3xx below.
			replayRead = !payload.IsDirect() && !payload.IsPluginProvider() && payload.OnReplayEdge
			if payload.IsDirect() || payload.IsPluginProvider() {
				rctx = withDirect(ctx, payload)
			} else if replayRead {
				rctx = withReplay(ctx)
			}
			if p := payload; p.hardExpiry() {
				rctx = context.WithValue(rctx, linkExpiredKey{}, func() bool { return f.e.svc.expired(p) })
			}
			return rctx
		}
		rctx := prepare()
		if isAnalysisRead(ctx) {
			f.analysis.requests.Add(1)
			f.e.svc.analysisTotals.requests.Add(1)
		}
		wireStart, wireEnd, wireSize := payload.wireRange(start, end)
		relinkFailed, replaced := false, false
		resp, tm, err := f.e.get(rctx, u, wireStart, wireEnd, wireSize, urgent, f.conns, func() (admittedRequest, error) {
			// A link can expire while the request waits for a connection:
			// take one new link before sending, never the old. Past its
			// refresh point alone it is still sent.
			if !payload.hardExpiry() || !f.e.svc.expired(payload) {
				return admittedRequest{rctx, u, wireStart, wireEnd, wireSize}, nil
			}
			if replaced {
				return admittedRequest{}, errLinkExpired // the replacement expired too: retry
			}
			next, g, err := f.link(ctx, false)
			if err == nil && isAnalysisRead(ctx) {
				err = f.e.svc.checkAnalysisAccount(next.Provider)
			}
			if err == nil {
				err = f.checkMediaPause(next.Provider, next.URL)
			}
			if err != nil {
				relinkFailed = true
				return admittedRequest{}, err
			}
			replaced = true
			snap, payload, gen, u = next, next, g, next.URL
			rctx = prepare()
			wireStart, wireEnd, wireSize = payload.wireRange(start, end)
			return admittedRequest{rctx, u, wireStart, wireEnd, wireSize}, nil
		})
		if relinkFailed || errors.Is(err, errLinkMoved) {
			return nil, tm, servedBy{}, err // as a failed link above
		}
		if errors.Is(err, errLinkExpired) {
			lastErr, rerouted = err, true // next attempt relinks at once
			continue
		}
		if err != nil && isAnalysisRead(ctx) && ctx.Err() == nil && !errors.Is(err, context.Canceled) {
			f.analysis.errors.Add(1)
			if f.e.svc != nil {
				f.e.svc.analysisTotals.errors.Add(1)
			}
		}
		if err != nil {
			if errors.Is(err, core.ErrBudgetExhausted) {
				return nil, tm, servedBy{}, err
			}
			if ctx.Err() != nil {
				return nil, tm, servedBy{}, ctx.Err()
			}
			lastErr = err
			if errors.Is(err, core.ErrStreamLimit) {
				continue
			}
			// A still-valid signed URL can point at a dead CDN node. Resume
			// this range on a fresh link on a live node, for read-ahead and
			// prefetch too: they meet the dead node first. A network outage
			// never establishes that the file is missing.
			if f.reroute(ctx, u, gen, start) {
				rerouted = true
				continue
			}
			if isConnRefused(err) && f.e.backoff != nil && f.e.backoff.down(urlHost(u)) {
				// No other route for now and the node refuses connections:
				// hand the session its failover instead of more refusals.
				break
			}
			continue
		}
		switch {
		case resp.StatusCode == http.StatusPartialContent:
			if err := checkPartialResponse(resp, wireStart, wireEnd, wireSize); err != nil {
				resp.Body.Close()
				return nil, tm, servedBy{}, directMediaError(payload, err)
			}
			if !payload.IsDirect() {
				served.provider = payload.Provider
			}
			if !payload.IsDirect() && !payload.IsPluginProvider() {
				// This edge answered with the right bytes. It becomes a
				// replay candidate only when a reader finishes the block.
				served.host = resp.Request.URL.Host
			}
			f.mu.Lock()
			if final := resp.Request.URL.String(); payload.IsDirect() && final != u && f.gen == gen {
				// Read the addon's redirect target directly until it fails.
				f.pl.URL = final
			}
			f.linkFails = 0
			f.mediaHealthyKey = mediaPauseKey(payload.Provider, u)
			f.mu.Unlock()
			return resp.Body, tm, served, nil
		case resp.StatusCode == http.StatusOK && wireStart == 0 && resp.ContentLength == wireSize:
			// A server that ignores Range but serves exactly this file.
			f.mu.Lock()
			f.mediaHealthyKey = mediaPauseKey(payload.Provider, u)
			f.mu.Unlock()
			if !payload.IsDirect() {
				served.provider = payload.Provider
			}
			return readCloser{Reader: io.LimitReader(resp.Body, end+1), Closer: resp.Body}, tm, served, nil
		case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden ||
			resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone || resp.StatusCode == http.StatusOK:
			// A 200 that is not this file (hosters answer dead links with an
			// HTML page) is a dead link too, not corrupt media.
			drain(resp)
			// Count each link generation once: concurrent requests that
			// failed on a link someone is already replacing just retry.
			f.mu.Lock()
			if gen != f.failedGen {
				f.failedGen = gen
				f.linkFails++
			}
			fails := f.linkFails
			f.mu.Unlock()
			if fails > maxLinkFailures {
				failure := core.ErrSourceUnavailable
				if payload.IsDirect() || payload.IsPluginProvider() {
					failure = core.ErrArticleMissing
				}
				return nil, tm, servedBy{}, directMediaError(payload, fmt.Errorf("debrid: link for %s keeps failing (HTTP %d): %w", f.name(), resp.StatusCode, failure))
			}
			if _, _, err := f.link(ctx, true, gen); err != nil {
				return nil, tm, servedBy{}, err
			}
			lastErr = fmt.Errorf("HTTP %d", resp.StatusCode)
		case resp.StatusCode == http.StatusRequestedRangeNotSatisfiable:
			drain(resp)
			return nil, tm, servedBy{}, fmt.Errorf("debrid: %s is shorter than expected: %w", f.name(), core.ErrArticleCorrupt)
		case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
			ra, _ := retryafter.Parse(resp.Header.Get("Retry-After"), f.e.now(), 0)
			lastErr = fmt.Errorf("HTTP %d", resp.StatusCode)
			if resp.StatusCode == http.StatusTooManyRequests || ra > 0 {
				// Error bodies can stall too. Headers establish the pause;
				// do not wait to drain an unneeded body on the Play path.
				resp.Body.Close()
				if resp.StatusCode == http.StatusTooManyRequests {
					if f.e.svc != nil {
						f.e.svc.pauseAnalysisAccount(payload.Provider, ra)
					}
					if isAnalysisRead(ctx) {
						f.analysis.errors.Add(1)
						if f.e.svc != nil {
							f.e.svc.analysisTotals.errors.Add(1)
						}
					}
					if attempt == 0 && urgent && ra > 0 && ra <= 3*time.Second {
						f.pauseMedia(payload.Provider, u, resp.StatusCode, ra)
						jitter := time.Duration(uint64(start)%250) * time.Millisecond
						if err := sleep(ctx, ra+jitter); err != nil {
							return nil, tm, servedBy{}, err
						}
						continue
					}
				}
				// A rate-limited CDN cannot become a healthy candidate by
				// retrying each block four times before Retry-After expires.
				// Share its pause across this account's files, return promptly
				// to source selection, and preserve transient classification.
				pauseErr := f.pauseMedia(payload.Provider, u, resp.StatusCode, ra)
				if resp.Request != nil && urlHost(resp.Request.URL.String()) != urlHost(u) {
					f.e.pauseMedia(payload.Provider, resp.Request.URL.String(), resp.StatusCode, ra)
				}
				if resp.StatusCode == http.StatusTooManyRequests && attempt == 0 && urgent && !payload.IsDirect() && f.e != nil && f.e.svc != nil && len(f.e.svc.active()) > 1 {
					if _, _, rerr := f.link(ctx, true, gen); rerr == nil {
						if np, _ := f.payload(); np.Provider != "" && np.Provider != payload.Provider {
							continue
						}
					}
				}
				return nil, tm, servedBy{}, pauseErr
			}
			drain(resp)
		case resp.StatusCode/100 == 3 && replayRead:
			// A replayed read's client refuses hops: a link that answers
			// with a redirect instead of our bytes does not stand where
			// it is, and the hop it refused would have received the
			// signed URL as Go's Referer header, token included. Count
			// it with the dead links and take a fresh one (which clears
			// the marker): the just-succeeded wave's spacing bars a
			// reroute, but not the need for another link. An unmarked
			// read's 3xx — a 304, a 300, or a hop without its Location,
			// which Go hands back even to a client that follows — stays
			// on the ordinary lane below: retrying there keeps the
			// transient class instead of escalating a CDN oddity into
			// a missing article.
			drain(resp)
			f.mu.Lock()
			if gen != f.failedGen {
				f.failedGen = gen
				f.linkFails++
			}
			fails := f.linkFails
			f.mu.Unlock()
			if fails > maxLinkFailures {
				return nil, tm, servedBy{}, fmt.Errorf("debrid: link for %s keeps failing (HTTP %d): %w", f.name(), resp.StatusCode, core.ErrSourceUnavailable)
			}
			if _, _, err := f.link(ctx, true, gen); err != nil {
				return nil, tm, servedBy{}, err
			}
			lastErr = fmt.Errorf("HTTP %d", resp.StatusCode)
		default:
			drain(resp)
			lastErr = fmt.Errorf("HTTP %d", resp.StatusCode)
		}
	}
	f.e.stats.errors.Add(1)
	return nil, timing{}, servedBy{}, fmt.Errorf("debrid: read %s: %w: %v", f.name(), core.ErrSourceUnavailable, lastErr)
}

type readCloser struct {
	io.Reader
	io.Closer
}

func drain(resp *http.Response) {
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	resp.Body.Close()
}

func checkPartialResponse(resp *http.Response, start, end, size int64) error {
	if err := checkContentRange(resp.Header.Get("Content-Range"), start, end, size); err != nil {
		return err
	}
	if want := min(end, size-1) - start + 1; resp.ContentLength > 0 && resp.ContentLength != want {
		return fmt.Errorf("debrid: partial response is %d bytes, expected %d: %w", resp.ContentLength, want, core.ErrSourceUnavailable)
	}
	return nil
}

func checkContentRange(v string, start, end, size int64) error {
	if v == "" {
		return nil // the reader checks the body length when the header is absent
	}
	unit, value, _ := strings.Cut(strings.TrimSpace(v), " ")
	rng, total, _ := strings.Cut(strings.TrimSpace(value), "/")
	from, to, _ := strings.Cut(rng, "-")
	first, firstErr := strconv.ParseUint(from, 10, 63)
	last, lastErr := strconv.ParseUint(to, 10, 63)
	if !strings.EqualFold(unit, "bytes") || firstErr != nil || lastErr != nil || last < first {
		return fmt.Errorf("debrid: invalid media range: %w", core.ErrSourceUnavailable)
	}
	if total != "*" {
		n, err := strconv.ParseUint(total, 10, 63)
		if err != nil {
			return fmt.Errorf("debrid: invalid media range size: %w", core.ErrSourceUnavailable)
		}
		if int64(n) != size {
			return fmt.Errorf("debrid: file is %d bytes, expected %d: %w", n, size, core.ErrArticleCorrupt)
		}
	}
	if int64(first) != start || int64(last) != min(end, size-1) {
		return fmt.Errorf("debrid: range %d-%d, asked %d-%d: %w", first, last, start, end, core.ErrSourceUnavailable)
	}
	return nil
}

// get issues one range request. Urgent requests are hedged: when the first
// byte has not arrived within the hedge delay, a duplicate request goes out
// on a separate connection pool and the first usable answer wins: a 206 of
// this range or a 200 of exactly this file (size bytes), with a first byte.
// errLinkMoved fails a request whose link moved to another host twice while
// it waited for admission.
var errLinkMoved = fmt.Errorf("debrid: link moved hosts during admission: %w", ErrTransient)

// errLinkExpired stops a request whose short link expired before it was
// sent; rangeGet retries it on a new link. linkExpiredKey carries the check.
var errLinkExpired = fmt.Errorf("debrid: link expired before sending: %w", ErrTransient)

type linkExpiredKey struct{}

// admittedRequest is what a request sends once admitted: its context, URL
// and wire range.
type admittedRequest struct {
	ctx              context.Context
	u                string
	start, end, size int64
}

// admitted, when set, runs once the request holds its connection slot and
// host admission, and returns what to send; its error fails the request.
func (e *Engine) get(ctx context.Context, u string, start, end, size int64, urgent bool, slots chan struct{}, admitted func() (admittedRequest, error)) (*http.Response, timing, error) {
	// Preempt drains before waiting on either per-file or host admission.
	// Holding this registration through header/first-byte acquisition also
	// prevents a newly abandoned background range from starting a drain.
	if gateUrgent(ctx) {
		done := e.gate.beginForeground(dialAddr(u))
		defer done()
	}
	// Count actual requests through body close, including probes and hedges.
	// A speculative duplicate may only use a spare slot; it must never
	// block the primary or exceed the provider's media connection budget.
	acquire := func(wait bool) bool {
		if !wait {
			select {
			case slots <- struct{}{}:
				return true
			default:
				return false
			}
		}
		select {
		case slots <- struct{}{}:
			return true
		case <-ctx.Done():
			return false
		}
	}
	// Owned CDN pools also queue on the host gate (add-on links use the
	// SSRF-guarded clients, which the gate does not cover).
	addr := ""
	_, direct := ctx.Value(directKey{}).(Payload)
	if !direct {
		addr = dialAddr(u)
	}
	priority := func() bool { return gateUrgent(ctx) }
	// A demand read of a plugin stream waits for its first byte on one
	// connection: no hedge duplicate, no cancel at bodyStallTimeout.
	pluginDemand := func(c context.Context) bool {
		p, ok := c.Value(directKey{}).(Payload)
		return ok && p.PluginStream && urgent
	}
	send := func(c context.Context, hc *http.Client, w *connWatch, host func()) (*http.Response, timing, error) {
		var once sync.Once
		release := func() { once.Do(func() { host(); <-slots }) }
		c, stop := context.WithCancel(c)
		resp, tm, err := e.send(c, hc, u, start, end, w)
		if err != nil {
			stop()
			release()
		} else {
			if resp.StatusCode == http.StatusTooManyRequests {
				// The host counts our connections: open fewer for a while,
				// also when this answer loses a hedge race.
				e.reduceHostCap(resp.Request.URL.String())
			}
			sb := newStallBody(resp.Body, e.stall, stop, release)
			if pluginDemand(c) && e.firstByte > e.stall {
				sb.first = e.firstByte
			}
			resp.Body = sb
		}
		return resp, tm, err
	}
	if !acquire(false) {
		if priority() {
			if stop, ok := e.speedChecks.Load(slots); ok {
				stop.(context.CancelFunc)()
			}
		}
		if !acquire(true) {
			return nil, timing{}, ctx.Err()
		}
	}
	preempt, _ := ctx.Value(fetchPreemptKey{}).(context.CancelFunc)
	host, err := e.gate.acquire(ctx, addr, priority, preempt)
	if err != nil {
		<-slots
		return nil, timing{}, err
	}
	for moved := false; admitted != nil; moved = true {
		next, err := admitted()
		if err != nil {
			host()
			<-slots
			return nil, timing{}, err
		}
		ctx, u, start, end, size = next.ctx, next.u, next.start, next.end, next.size
		_, direct = ctx.Value(directKey{}).(Payload)
		nextAddr := ""
		if !direct {
			nextAddr = dialAddr(u)
		}
		if nextAddr == addr {
			break
		}
		// The new link stands on another host: admit it there and check it
		// once more. A second move fails this request.
		host()
		if moved {
			<-slots
			return nil, timing{}, errLinkMoved
		}
		addr = nextAddr
		if gateUrgent(ctx) {
			done := e.gate.beginForeground(addr)
			defer done()
		}
		if host, err = e.gate.acquire(ctx, addr, priority, preempt); err != nil {
			<-slots
			return nil, timing{}, err
		}
	}
	if !urgent || !priority() || e.delay < 0 || pluginDemand(ctx) {
		return send(ctx, e.hc, nil, host)
	}
	type result struct {
		resp   *http.Response
		tm     timing
		err    error
		cancel context.CancelFunc
		hedge  bool
		usable bool
	}
	results := make(chan result, 2)
	var cancels []context.CancelFunc
	launch := func(hc *http.Client, hedge bool, w *connWatch, host func()) {
		rctx, cancel := context.WithCancel(ctx)
		if hedge {
			rctx = context.WithValue(rctx, hedgeDialKey{}, true)
		}
		cancels = append(cancels, cancel)
		go func() {
			resp, tm, err := send(rctx, hc, w, host)
			usable := false
			if err == nil {
				switch resp.StatusCode {
				case http.StatusPartialContent:
					usable = checkPartialResponse(resp, start, end, size) == nil
				case http.StatusOK:
					usable = start == 0 && resp.ContentLength == size
				}
			}
			if usable {
				br := newPeekBody(resp.Body)
				if head, perr := br.peek(); perr != nil && perr != io.EOF {
					resp.Body.Close()
					err, usable = perr, false
				} else if len(head) == 0 {
					// An empty answer is a cut connection, not this range.
					resp.Body.Close()
					err, usable = io.ErrUnexpectedEOF, false
				} else {
					resp.Body = br
				}
			}
			results <- result{resp: resp, tm: tm, err: err, cancel: cancel, hedge: hedge, usable: usable}
		}()
	}
	// The hedge covers a slow first byte on a live connection. While the
	// primary is still dialing or handshaking, a duplicate would only add
	// another handshake to the same slow edge: wait for the primary's
	// connection, then give it the full hedge delay.
	watch := newConnWatch()
	launch(e.hc, false, watch, host)
	timer := time.NewTimer(e.delay)
	defer timer.Stop()
	pending, hedged := 1, false
	var connected <-chan struct{} // set while a hedge waits on the primary's connection
	var firstErr *result
	// An HTTP error that lost the race keeps only its headers, so the caller
	// still sees its status and Retry-After when no leg delivers.
	var held *result
	hold := func(r result) {
		r.cancel()
		r.resp.Body.Close()
		r.resp.Body = http.NoBody
		held = &r
	}
	// A cancelled read returns the cancellation, not the kept answer.
	giveHeld := func() (*http.Response, timing, error) {
		if err := ctx.Err(); err != nil {
			return nil, timing{}, err
		}
		return held.resp, held.tm, nil
	}
	// rank orders HTTP errors for the caller: a throttle answer first, then
	// the dead-link answers that drive a link refresh (a replayed edge's
	// redirect among them).
	rank := func(resp *http.Response) int {
		switch s := resp.StatusCode; {
		case s == http.StatusTooManyRequests || s >= 500 && retryAfter(resp.Header.Get("Retry-After")) > 0:
			return 2
		case s == http.StatusPartialContent || s == http.StatusRequestedRangeNotSatisfiable:
			// Prefer a retryable status over an unusable range.
			return -1
		case s == http.StatusUnauthorized || s == http.StatusForbidden || s == http.StatusNotFound || s == http.StatusGone || s == http.StatusOK,
			s/100 == 3 && onReplayEdge(ctx):
			return 1
		}
		return 0
	}
	tryHedge := func() {
		hedged = true
		if ctx.Err() == nil && e.limit.hedgeAllowed(dialAddr(u)) && acquire(false) {
			hedgeHost, ok := e.gate.tryAcquire(addr)
			if !ok {
				<-slots
				return
			}
			e.stats.hedges.Add(1)
			launch(e.hedge, true, nil, hedgeHost)
			pending++
		}
	}
	cleanup := func(n int) {
		go func() {
			for ; n > 0; n-- {
				l := <-results
				if l.err == nil {
					l.resp.Body.Close()
				}
				l.cancel()
			}
		}()
	}
	for pending > 0 {
		select {
		case r := <-results:
			pending--
			if err := ctx.Err(); err != nil {
				for _, cancel := range cancels {
					cancel()
				}
				if r.err == nil {
					r.resp.Body.Close()
				}
				if pending > 0 {
					cleanup(pending)
				}
				return nil, timing{}, err
			}
			if r.err == nil && !r.usable && hedged {
				if pending > 0 {
					// The other leg may still deliver: wait for it.
					hold(r)
					continue
				}
				if held != nil && rank(held.resp) > rank(r.resp) {
					r.cancel()
					r.resp.Body.Close()
					return giveHeld()
				}
			}
			if r.err == nil {
				// Cancel the loser now, not after its stalled body returns.
				for i, cancel := range cancels {
					if (i == 1) != r.hedge {
						cancel()
					}
				}
				if pending > 0 {
					cleanup(pending)
				}
				if r.hedge && r.usable {
					e.stats.hedgeWins.Add(1)
				}
				r.resp.Body = cancelOnClose{ReadCloser: r.resp.Body, cancel: r.cancel}
				return r.resp, r.tm, nil
			}
			r.cancel()
			if firstErr == nil {
				firstErr = &r
			}
			if !hedged {
				tryHedge()
			}
		case <-timer.C:
			if hedged {
				break
			}
			if watch.connecting() {
				connected = watch.ready
				break
			}
			tryHedge()
		case <-connected:
			connected = nil
			if !hedged {
				timer.Reset(e.delay)
			}
		case <-ctx.Done():
			for _, cancel := range cancels {
				cancel()
			}
			cleanup(pending)
			return nil, timing{}, ctx.Err()
		}
	}
	if held != nil {
		return giveHeld()
	}
	return nil, firstErr.tm, firstErr.err
}

// stallBody ends a response whose body delivers no bytes for d by
// cancelling its request, so a stalled CDN connection fails like a dropped
// one (and is resumed) instead of blocking its reader forever. Close also
// returns the request's connection slot. Close may run concurrently with
// Read, so the timer is created up front and only touched through its
// (concurrency-safe) methods.
type stallBody struct {
	rc      io.ReadCloser
	stop    context.CancelFunc
	release func()
	d       time.Duration
	first   time.Duration // limit until the first byte arrives; 0 = d
	started bool          // a Read has returned bytes (Read is single-reader)
	timer   *time.Timer   // nil when d <= 0
	fired   atomic.Bool
}

func newStallBody(rc io.ReadCloser, d time.Duration, stop context.CancelFunc, release func()) *stallBody {
	b := &stallBody{rc: rc, stop: stop, release: release, d: d}
	if d > 0 {
		b.timer = time.AfterFunc(d, func() { b.fired.Store(true); b.stop() })
		b.timer.Stop()
	}
	return b
}

func (b *stallBody) Read(p []byte) (int, error) {
	if b.timer == nil {
		return b.rc.Read(p)
	}
	limit := b.d
	if !b.started && b.first > limit {
		limit = b.first
	}
	b.timer.Reset(limit)
	n, err := b.rc.Read(p)
	b.timer.Stop()
	if err != nil && b.fired.Load() {
		err = errBodyStalled
		if !b.started && b.first > 0 {
			err = errFirstByteStalled
		}
	}
	if n > 0 {
		b.started = true
	}
	return n, err
}

func (b *stallBody) Close() error {
	if b.timer != nil {
		b.timer.Stop()
	}
	err := b.rc.Close()
	b.stop()
	b.release()
	return err
}

type cancelOnClose struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (c cancelOnClose) Close() error {
	err := c.ReadCloser.Close()
	c.cancel()
	return err
}

// peekBody buffers the first byte of a response body.
type peekBody struct {
	rc   io.ReadCloser
	head []byte
	err  error
}

func newPeekBody(rc io.ReadCloser) *peekBody { return &peekBody{rc: rc} }

func (p *peekBody) peek() ([]byte, error) {
	if p.head == nil && p.err == nil {
		b := make([]byte, 1)
		n, err := p.rc.Read(b)
		for n == 0 && err == nil {
			n, err = p.rc.Read(b)
		}
		p.head, p.err = b[:n], err
	}
	return p.head, p.err
}

func (p *peekBody) Read(b []byte) (int, error) {
	if len(p.head) > 0 {
		n := copy(b, p.head)
		p.head = p.head[n:]
		return n, nil
	}
	if p.err != nil {
		return 0, p.err
	}
	return p.rc.Read(b)
}

func (p *peekBody) Close() error { return p.rc.Close() }

// connWatch reports whether a request is still setting up its connection
// (DNS, dial, TLS) or has one it can send on.
type connWatch struct {
	dialing atomic.Bool
	ready   chan struct{} // closed once the request has a connection
	once    sync.Once
}

func newConnWatch() *connWatch { return &connWatch{ready: make(chan struct{})} }

func (w *connWatch) setDialing() { w.dialing.Store(true) }
func (w *connWatch) gotConn()    { w.once.Do(func() { close(w.ready) }) }

// connecting is true while a dial or handshake is under way. A transport
// that reports no connection events (tests' fake round trippers) never is.
func (w *connWatch) connecting() bool {
	select {
	case <-w.ready:
		return false
	default:
		return w.dialing.Load()
	}
}

// reduceHostCap lowers the connection cap for raw's host for a cooldown
// after it reset a connection or answered 429.
func (e *Engine) reduceHostCap(raw string) {
	if e.limit != nil {
		e.limit.reduce(dialAddr(raw))
	}
}

func (e *Engine) send(ctx context.Context, hc *http.Client, u string, start, end int64, w *connWatch) (*http.Response, timing, error) {
	if err := core.SpendBackground(ctx, "bytes", "debrid", max(1, end-start+1)); err != nil {
		return nil, timing{}, err
	}
	var began time.Time
	var connStart, connect, ttfb, gotConn atomic.Int64
	reused := false
	dialing := func() {
		if w != nil {
			w.setDialing()
		}
	}
	trace := &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			noteCapReadStarted(ctx)
			gotConn.Store(int64(time.Since(began)))
			reused = info.Reused
			if w != nil {
				w.gotConn()
			}
		},
		DNSStart:          func(httptrace.DNSStartInfo) { dialing() },
		TLSHandshakeStart: dialing,
		ConnectStart: func(string, string) {
			dialing()
			connStart.CompareAndSwap(0, int64(time.Since(began)))
		},
		ConnectDone: func(_, _ string, err error) {
			if err == nil {
				connect.Store(int64(time.Since(began)) - connStart.Load())
			}
		},
		TLSHandshakeDone: func(tls.ConnectionState, error) {
			connect.Store(int64(time.Since(began)) - connStart.Load())
		},
		GotFirstResponseByte: func() { ttfb.Store(int64(time.Since(began))) },
	}
	req, err := http.NewRequestWithContext(httptrace.WithClientTrace(ctx, trace), http.MethodGet, u, nil)
	if err != nil {
		return nil, timing{}, fmt.Errorf("debrid: bad media URL: %w", core.ErrSourceUnavailable)
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
	req.Header.Set("User-Agent", httpclient.UserAgent())
	if p, ok := ctx.Value(directKey{}).(Payload); ok {
		// Addon links go through the SSRF guard, never the CDN pools.
		e.svc.direct.init()
		if hc == e.hedge {
			hc = e.svc.direct.hedge
		} else {
			hc = e.svc.direct.primary
		}
		req = prepareDirect(req, p)
	}
	if onReplayEdge(ctx) { // the link rides a remembered edge: no hops
		if hc == e.hc {
			hc = e.hcReplay
		} else if hc == e.hedge { // hedged attempts refuse the redirect too
			hc = e.hedgeReplay
		}
	}
	host := req.URL.Host
	if err := e.backoff.wait(ctx, host); err != nil {
		return nil, timing{}, err
	}
	if expired, ok := ctx.Value(linkExpiredKey{}).(func() bool); ok && expired() {
		return nil, timing{}, errLinkExpired
	}
	began = time.Now()
	var resp *http.Response
	if p, ok := ctx.Value(directKey{}).(Payload); ok {
		resp, err = e.svc.directRequest(hc, req, p)
	} else {
		resp, err = hc.Do(req)
	}
	if errors.Is(err, errSpeedDialBusy) {
		return nil, timing{}, errSpeedDialBusy
	}
	switch {
	case err == nil:
		noteCapReadStarted(ctx) // transports without httptrace still bound the initial read
		e.backoff.success(host)
	case ctx.Err() == nil:
		// A connect, TLS or transport failure, not a cancelled request
		// (hedge losers and seeks cancel theirs).
		e.backoff.failure(host)
		if isConnReset(err) || isConnRefused(err) {
			e.reduceHostCap(u)
		}
	}
	tm := timing{connect: time.Duration(connect.Load()), ttfb: time.Duration(ttfb.Load())}
	if took := time.Since(began); took > time.Second {
		// A slow first byte stalls ffmpeg at a start or seek; say whether
		// the time went to waiting for a connection, dialing or the CDN.
		e.log.Info("slow media response", "took", took, "connWait", time.Duration(gotConn.Load())-tm.connect,
			"connect", tm.connect, "ttfb", tm.ttfb, "reused", reused, "bytes", end-start+1, "err", err != nil)
	}
	if err != nil {
		if errors.Is(err, core.ErrStreamLimit) {
			return nil, tm, err
		}
		return nil, tm, fmt.Errorf("debrid: media request: %w: %v", core.ErrSourceUnavailable, sanitize(err))
	}
	return resp, tm, nil
}

// ---------------------------------------------------------------------------
// MediaSource.

// httpSource is one open handle on a debrid file. It implements
// core.MediaSource plus the context-aware read variants the playback layer
// type-asserts (ReadAtContext, ReadAtPrefetchContext, ReadMetadataAtContext).
type httpSource struct {
	f            *remoteFile
	speedAccount *entry
	speedSample  sync.Once

	mu       sync.Mutex
	last     int64       // last block a live read touched
	priority func() bool // source-open role, including a promotable warm-up
	raCtx    context.Context
	raCancel context.CancelFunc
	closed   bool
	playing  bool          // counted in f.playback until Close
	sustain  sourceSustain // guarded by mu; metered only by foreground reads
}

// SetPlaybackDuration implements core.PlaybackDurationSetter using the duration
// playback already obtained from its probe or remembered media descriptor.
// It adds no work until a foreground reader asks for read-ahead.
func (s *httpSource) SetPlaybackDuration(d time.Duration) {
	if d > 0 {
		s.SetPlaybackRate(int64(float64(s.f.size) / d.Seconds()))
	}
}

// Multiple handles can be reading this file. A duration-only hint must not
// overwrite the peak already observed by another handle.
func (s *httpSource) SetPlaybackRate(bytesPerSecond int64) {
	for current := s.f.bitrateFloor.Load(); bytesPerSecond > current; current = s.f.bitrateFloor.Load() {
		if s.f.bitrateFloor.CompareAndSwap(current, bytesPerSecond) {
			return
		}
	}
}

var _ core.PlaybackDurationSetter = (*httpSource)(nil)
var _ core.PlaybackRateSetter = (*httpSource)(nil)

func (s *httpSource) MediaCapWaitKnown() bool { p, _ := s.f.payload(); return !p.IsDirect() }

func (s *httpSource) Size() int64       { return s.f.size }
func (s *httpSource) Name() string      { p, _ := s.f.payload(); return p.Name() }
func (s *httpSource) ReleaseID() string { return s.f.id }

// BufferedAhead reports contiguous downloaded blocks after the last read.
func (s *httpSource) BufferedAhead() int64 {
	s.mu.Lock()
	last := s.last
	s.mu.Unlock()
	if last < 0 {
		return 0
	}
	f := s.f
	f.bmu.Lock()
	defer f.bmu.Unlock()
	idx := last + 1
	for idx < f.nblocks && f.presentLocked(idx) {
		idx++
	}
	return int64(idx-last-1) * f.e.block
}

func payloadOrigin(p Payload) string {
	if p.IsDirect() {
		return "HTTP"
	}
	if label, ok := kindLabel(p.Kind); ok {
		return label
	}
	if p.Kind != "" {
		return p.Kind
	}
	return "Debrid"
}

// Origin implements core.OriginSource with the debrid service's name.
func (s *httpSource) Origin() string {
	p, _ := s.f.payload()
	return payloadOrigin(p)
}

// RetryDirectPlay keeps the file representation stable across a temporary CDN
// failure: native clients retry the same Range URL without a new decision.
func (s *httpSource) RetryDirectPlay() bool {
	return s == nil || s.f == nil || !s.f.isRateLimited()
}

func (s *httpSource) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	if s.playing {
		s.f.playback.Add(-1)
	}
	s.raCancel()
	s.mu.Unlock()
	s.f.e.releaseFile(s.f)
	return nil
}

func (s *httpSource) ReadAt(p []byte, off int64) (int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), readAtDefaultBudget)
	defer cancel()
	if s.priority != nil {
		ctx = context.WithValue(ctx, readPriorityKey{}, s.priority)
	}
	return s.read(ctx, p, off, fetchUrgent, true)
}

func (s *httpSource) ReadAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	if core.IsPlaybackProbe(ctx) {
		return s.ReadMetadataAtContext(ctx, p, off)
	}
	if isAnalysisRead(ctx) {
		return s.ReadAtAnalysisContext(ctx, p, off)
	}
	return s.read(ctx, p, off, fetchUrgent, true)
}

type concurrentRangeKey struct{}

func (s *httpSource) ReadAtConcurrentContext(ctx context.Context, p []byte, off int64) (int, error) {
	return s.ReadAtContext(context.WithValue(ctx, concurrentRangeKey{}, true), p, off)
}

// ReadAtPrefetchContext reads at background priority without read-ahead.
func (s *httpSource) ReadAtPrefetchContext(ctx context.Context, p []byte, off int64) (int, error) {
	return s.read(ctx, p, off, fetchPrefetch, false)
}

// ReadMetadataAtContext serves container-index reads: urgent, but they jump
// around the file, so they neither count as seeks nor trigger read-ahead.
func (s *httpSource) ReadMetadataAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	if isAnalysisRead(ctx) {
		return s.ReadAtAnalysisContext(ctx, p, off)
	}
	// Probe ranges own only the blocks they ask for. Do not leave their
	// response bodies holding connections after the probe has its bytes.
	epoch, cancel := newSeekEpoch(ctx)
	defer func() {
		cancel()
		runs, _ := epoch.Value(seekRunsKey{}).(*seekRuns)
		runs.wait()
	}()
	return s.read(epoch, p, off, fetchMetadata, false)
}

func (s *httpSource) read(ctx context.Context, p []byte, off int64, mode fetchMode, live bool) (int, error) {
	f := s.f
	if measurement := core.MediaCapWaitFrom(ctx); measurement != nil && s.MediaCapWaitKnown() && measurement.BeginRead() {
		ctx = context.WithValue(ctx, capResponseKey{}, &capResponseRead{measurement: measurement, began: time.Now()})
	}
	if core.SourceReadOrigin(ctx).Component == "" {
		ctx = core.WithReadOrigin(ctx, "debrid.source", mode.String())
	}
	if live && !core.IsSpeculative(ctx) && !isAnalysisRead(ctx) && f.e.svc != nil {
		payload, _ := f.payload()
		f.e.svc.noteAnalysisLive(payload.Provider)
	}
	if off < 0 {
		return 0, fmt.Errorf("debrid: negative offset")
	}
	if off >= f.size {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	end := min(off+int64(len(p)), f.size)
	first, lastBlock := off/f.e.block, (end-1)/f.e.block
	maxRun, _, _ := f.e.tuning()
	// Blocks are published as their bytes arrive, so a long run costs no
	// first-byte latency. Debrid CDNs rate-limit requests, not bytes: one
	// request that covers what the reader will want next beats a ramp of
	// small ones (TorBox answers bursts with a five-minute 429).
	runLen := min(maxRun, freshRunBlocks)
	if !live {
		runLen = min(maxRun, max(1, lastBlock-first+1))
	}
	var liveRun, meterEpoch context.Context
	var firstFlight *blockFlight
	if mode == fetchMetadata {
		liveRun = ctx
	}
	n := 0
	if live && callerUrgent(ctx) && !core.IsPlaybackProbe(ctx) && !core.IsSpeculative(ctx) {
		s.beginConsumption(f.e.now())
		defer func() {
			s.recordConsumption(n, off, meterEpoch)
			if n > 0 && s.speedAccount != nil && !core.IsSpeculative(ctx) {
				s.speedSample.Do(func() {
					payload, _ := f.payload()
					s.speedAccount.rememberSpeedSample(f.e.now(), f.id, payload)
				})
			}
		}()
	}
	if live {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return 0, errors.New("debrid: read on closed source")
		}
		if !s.playing && callerUrgent(ctx) {
			s.playing = true
			f.playback.Add(1)
		}
		// A short forward skip onto blocks read-ahead already holds or is
		// fetching keeps those runs; anything else is a seek.
		sequential := s.last >= 0 && first >= s.last && first <= s.last+2
		if !sequential {
			f.bmu.Lock()
			// Overlapping forward HTTP requests may arrive out of order.
			// A cached or in-flight block needs no new seek connection,
			// including when it is just behind the latest request.
			sequential = f.presentLocked(first)
			f.bmu.Unlock()
		}
		// The first live read needs the same handover as a seek, even at
		// the head: preparation must yield before playback takes a slot.
		seek := s.last < 0 || !sequential
		var oldRuns *seekRuns
		seekEnded := false
		if seek {
			oldRuns, _ = s.raCtx.Value(seekRunsKey{}).(*seekRuns)
			s.sustain.playhead = off
			s.raCancel()
			s.raCtx, s.raCancel = newSeekEpoch(f.ctx)
			f.beginUrgentSeek()
			defer func() {
				if !seekEnded {
					f.endUrgentSeek()
				}
			}()
		}
		if sequential {
			runLen = min(maxRun, 4)
		}
		s.last = lastBlock
		// Encoder range bytes belong to their active request. A concurrent
		// Matroska header/tail/seek range may retire the source's speculative
		// epoch, but cannot cancel another live HTTP response's producer.
		// Request cancellation still retires the urgent run; joined readers
		// retry an abandoned flight under their own request context.
		liveRun = s.raCtx
		meterEpoch = s.raCtx
		if concurrent, _ := ctx.Value(concurrentRangeKey{}).(bool); concurrent {
			liveRun = ctx
		}
		s.mu.Unlock()
		if seek {
			// Retired foreground ranges abort and background drains yield.
			// Await their body close and slot release here,
			// before the new foreground GET enters host admission.
			oldRuns.wait()
			f.endUrgentSeek()
			seekEnded = true
			if err := ctx.Err(); err != nil {
				return 0, err
			}
		}
		// Every client range registers foreground demand before speculation,
		// including the first head range and overlapping startup ranges.
		f.bmu.Lock()
		present := f.presentLocked(first)
		fl := f.flights[first]
		f.bmu.Unlock()
		if !present {
			fl, _ = f.startRun(withAccountSample(inheritReadPriority(liveRun, ctx), ctx), first,
				min(maxRun, max(runLen, lastBlock-first+1)), mode, false)
		}
		firstFlight = fl
		if fl != nil && fl.demand != nil && callerUrgent(ctx) {
			f.promoteDemand(fl)
		}
		// Start the entire bounded burst before waiting for the playhead.
		s.readAhead(ctx, lastBlock)
	}
	for idx := first; idx <= lastBlock; idx++ {
		var initial *blockFlight
		if idx == first {
			initial = firstFlight
		}
		data, err := f.block(ctx, idx, mode, min(maxRun, max(runLen, lastBlock-idx+1)), liveRun, initial)
		if err != nil {
			return n, err
		}
		// A proactive run can publish into memory before block examines it. Keep
		// its admission measurement even when that lookup has become a cache hit.
		if idx == first && firstFlight != nil {
			if read, _ := ctx.Value(capResponseKey{}).(*capResponseRead); read != nil {
				read.measurement.FirstUpstream(firstFlight.capWait.since(read.began))
			}
		}
		from := int64(0)
		if idx == first {
			from = off - idx*f.e.block
		}
		n += copy(p[n:], data[from:])
	}
	// Cached deliveries must keep a degraded route exploring too: a fully
	// buffered reader may otherwise never complete another network fetch.
	if n > 0 && live && !core.IsSpeculative(ctx) && !isAnalysisRead(ctx) {
		f.kickDiscovery()
	}
	if int64(n) < int64(len(p)) {
		return n, io.EOF
	}
	return n, nil
}

// readAhead is topped up only by a live reader; it has no background pump.
func (s *httpSource) readAhead(caller context.Context, from int64) {
	f := s.f
	maxRun, _, fixed := f.e.tuning()
	if fixed < 0 || f.isRateLimited() {
		return
	}
	s.mu.Lock()
	ctx, closed, rate, measured := s.raCtx, s.closed, s.sustain.rate, s.sustain.measured
	s.mu.Unlock()
	if closed || ctx.Err() != nil {
		return
	}
	// Evaluate the source's current reserve when the transport actually dials,
	// including retries after a run has waited in admission.
	epoch := ctx
	ctx = withAccountSample(ctx, caller)
	ctx = core.WithReadOrigin(ctx, "debrid.readahead", "after client read")
	ctx = context.WithValue(ctx, readAheadDialKey{}, func() bool { return s.readAheadDialUrgent(epoch) })
	capRuns := min(cap(f.conns), defaultHostConnections)
	if f.e.limit != nil {
		p, _ := f.payload()
		f.e.limit.mu.Lock()
		hostCap, _ := f.e.limit.limitLocked(dialAddr(p.URL))
		f.e.limit.mu.Unlock()
		capRuns = min(capRuns, hostCap)
	}
	f.bmu.Lock()
	tput := f.tput
	f.bmu.Unlock()
	window, parallel := sustainPolicy(rate, float64(f.bitrateFloor.Load()), tput, s.aheadBudget(), fixed, capRuns, measured)
	lastIdx := min(f.nblocks-1, from+window/f.e.block)
	run := min(maxRun, freshRunBlocks)
	if measured {
		run = maxRun
		if parallel == 1 && capRuns > 1 && s.readAheadDialUrgent(epoch) {
			parallel = 2
		}
	}
	for idx := from + 1; idx <= lastIdx; {
		f.bmu.Lock()
		present := f.presentLocked(idx)
		runs := f.runCount
		f.bmu.Unlock()
		if present {
			idx++
			continue
		}
		if runs >= parallel {
			return
		}
		// Never queue speculative flights. Playback may use the fourth
		// connection when measured demand requires it; prefetch still uses
		// only raSlots, and all dials retain their existing priority/cap.
		runCtx := ctx
		slot := f.raSlots
		select {
		case slot <- struct{}{}:
		default:
			if parallel <= cap(f.raSlots) {
				return
			}
			slot = f.sustainSlot
			select {
			case slot <- struct{}{}:
				runCtx = context.WithValue(ctx, sustainSlotKey{}, true)
			default:
				return
			}
		}
		n := min(run, lastIdx-idx+1)
		if !measured {
			// Share even a small startup horizon across all available slots,
			// including when the foreground run already covers its head.
			n = min(n, max(1, (lastIdx-idx+1)/int64(max(1, parallel-runs))))
		}
		if _, started := f.startRun(runCtx, idx, n, fetchReadAhead, true); !started {
			<-slot
		}
		idx += n
		run = min(run*2, maxRun)
	}
}
