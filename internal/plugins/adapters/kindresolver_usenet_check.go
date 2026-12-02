package adapters

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"
	"sync/atomic"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/kindstream"
	"github.com/braedonsaunders/ether/internal/nzb"
	"github.com/braedonsaunders/ether/internal/plugins"
	"github.com/braedonsaunders/ether/internal/resolver"
	"github.com/braedonsaunders/ether/internal/stream"
)

const (
	maxUsenetCheckCacheEntries = resolver.MaxUsenetVerdictEntries
	usenetCheckPositiveTTL     = resolver.UsenetVerdictPositiveTTL
	usenetCheckNegativeTTL     = resolver.UsenetVerdictNegativeTTL
	usenetCheckTimeout         = 15 * time.Second
)

type usenetArticleChecker interface {
	CheckArticles(ctx context.Context, releaseID string, nzbData []byte) (core.UsenetCheckResult, error)
}

type usenetFileArticleChecker interface {
	CheckFileArticles(context.Context, string, []byte, *core.ReleaseTarget) (core.UsenetCheckResult, error)
}

func usenetFileSelector(index *int, name string) string {
	name = strings.TrimSpace(name)
	if name != "" {
		name = path.Base(strings.ReplaceAll(name, `\`, "/"))
	}
	if index != nil {
		return fmt.Sprintf("%d:%s", *index, name)
	}
	if name != "" {
		return "name:" + name
	}
	return ""
}

func scopedUsenetKey(key, selector string) string {
	if key == "" || selector == "" {
		return key
	}
	return "usenet-file:" + hashNZBBytes([]byte(selector)) + ":" + key
}

func normalizeNZBKey(nzbURL string) string {
	return strings.TrimSpace(nzbURL)
}

func hashNZBBytes(data []byte) string {
	if len(data) == 0 {
		return ""
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (r *KindResolver) verdicts() *resolver.UsenetVerdictCache {
	if r == nil {
		return nil
	}
	return r.usenetVerdicts
}

func usenetCheckCandidate(q core.SourceQuery) core.SourceCandidate {
	cand := core.SourceCandidate{
		NZBURL: strings.TrimSpace(q.NZBURL),
		NZBRef: strings.TrimSpace(q.NZBRef),
	}
	if q.Candidate != nil {
		cand = *q.Candidate
		if q.NZBRef != "" {
			cand.NZBRef = strings.TrimSpace(q.NZBRef)
		}
		cand.NZBURL = strings.TrimSpace(cand.NZBURL)
		if strings.TrimSpace(q.NZBURL) != "" {
			cand.NZBURL = strings.TrimSpace(q.NZBURL)
		}
	}
	return cand
}

// PeekUsenetCheck returns a live shared verdict without fetching an NZB or
// spending allowance. A requested probe with no cached facts needs admission.
func (r *KindResolver) PeekUsenetCheck(pluginID string, q core.SourceQuery) (core.SourceCandidate, bool) {
	if r == nil {
		return core.SourceCandidate{}, false
	}
	cand := r.stripCandidateAuth(usenetCheckCandidate(q))
	releaseKey := candidateNZBKey(cand)
	if releaseKey == "" || (cand.FileIndex != nil && *cand.FileIndex < 0) {
		return core.SourceCandidate{}, false
	}
	verdict, ok := r.lookupSelectedUsenetCheck(releaseKey, "", "", usenetFileSelector(cand.FileIndex, cand.File))
	if !ok || !r.completeCachedUsenetCheck(pluginID, q.Probe, cand, &verdict) {
		return core.SourceCandidate{}, false
	}
	cand.UsenetCheck = &verdict
	return r.publicReleaseLinks(cand), true
}

func usenetProbeSource(cand core.SourceCandidate) core.PlayableSource {
	// The probe is for this NZB even if the search result also has torrent
	// locators. Use the same release and optional file selector as Play.
	target := core.SourceCandidate{
		NZBRef: cand.NZBRef, NZBURL: cand.NZBURL, FileIndex: cand.FileIndex, File: cand.File,
		Indexer: cand.Indexer, IndexerID: cand.IndexerID,
	}
	return core.PlayableSource{Release: &core.ReleaseHint{Candidate: &target}}
}

func (r *KindResolver) completeCachedUsenetCheck(pluginID string, probe bool, cand core.SourceCandidate, verdict *core.UsenetCheckResult) bool {
	if !probe || !verdict.Available {
		return true
	}
	info, hit := r.cachedSourceProbe(pluginID, usenetProbeSource(cand), "", 0)
	if hit {
		facts := mediaProbeResultFromInfo(info, info.Size)
		verdict.Probe = &facts
	}
	return hit
}

func (r *KindResolver) checkUsenetCandidate(ctx context.Context, pluginID string, cand core.SourceCandidate, probe bool, timeoutMS int) (core.UsenetCheckResult, error) {
	releaseKey := candidateNZBKey(cand)
	if releaseKey == "" {
		return core.UsenetCheckResult{}, fmt.Errorf("kindresolver: usenet_check requires an nzbUrl")
	}
	if cand.FileIndex != nil && *cand.FileIndex < 0 {
		return core.UsenetCheckResult{}, core.ErrWrongContent
	}
	selector := usenetFileSelector(cand.FileIndex, cand.File)
	workKey := "usenet_check:" + scopedUsenetKey(releaseKey, selector)
	cached, hit := r.lookupSelectedUsenetCheck(releaseKey, "", "", selector)
	if hit && r.completeCachedUsenetCheck(pluginID, probe, cand, &cached) {
		noteResolveSourceWork(ctx, workKey, true)
		return cached, nil
	}
	checker, ok := r.engine.(usenetArticleChecker)
	if !ok || r.indexer == nil || (r.usenetServing != nil && !r.usenetServing()) {
		if hit {
			cached.ProbeError = "unavailable"
			return cached, nil
		}
		return core.UsenetCheckResult{}, core.ErrNotAvailable
	}

	// Fetch the original descriptor through the indexer and shared vault so
	// sample attribution uses the original NZB document indices.
	wholeCand := cand
	wholeCand.FileIndex, wholeCand.File = nil, ""
	wholeCand.InfoHash, wholeCand.Magnet, wholeCand.TorrentURL, wholeCand.TorrentRef = "", "", "", ""
	rel, err := releaseFromHint(core.ReleaseHint{Candidate: &wholeCand}, "plugin-kind-usenet-check")
	if err != nil {
		return core.UsenetCheckResult{}, err
	}
	rel.Protocol = core.ProtocolUsenet
	rel.Target = nil

	baseCtx := ctx
	if !core.IsBackgroundCheck(baseCtx) {
		if onDemandReleaseOpen(ctx) {
			// The plugin explicitly selected a candidate for an active
			// check. Article reads still use background priority.
			baseCtx = core.WithSpeculativeGrabs(baseCtx)
		}
		baseCtx = core.WithBackgroundBudget(baseCtx, func(context.Context, string, string, int64) error { return nil })
	}

	timeout := usenetCheckTimeout
	if probe {
		// A probe flight serves only this plugin and file selection. It
		// must never attach probe facts to the shared article verdict.
		workKey += ":probe:" + hashNZBBytes([]byte(pluginID))
		timeout += plugins.MediaProbeTimeout
	}
	endWork := beginResolveSourceWork(ctx, workKey)
	defer endWork()

	// With timeoutMs the wait is capped; on expiry the caller gets a started
	// answer and the check keeps running for a later call to join.
	raw, joined, err := r.runDetachedSourceFlightWithin(baseCtx, workKey, timeout, func(workCtx context.Context) (any, error) {
		checkCtx, cancel := context.WithTimeout(workCtx, usenetCheckTimeout)
		defer cancel()
		data, err := r.fetchPluginNZB(checkCtx, rel)
		if err != nil {
			if hit && probe {
				cached.ProbeError = usenetProbeError(err)
				return cached, nil
			}
			return core.UsenetCheckResult{}, err
		}
		nzbHash := hashNZBBytes(data)
		var contentID string
		if selector == "" {
			contentID, _, _, _ = nzb.InspectContent(data)
		}
		res, ok := r.lookupSelectedUsenetCheck(releaseKey, nzbHash, contentID, selector)
		if !ok {
			if selector == "" {
				res, err = checker.CheckArticles(checkCtx, rel.ID, data)
			} else if fileChecker, ok := checker.(usenetFileArticleChecker); ok {
				target := &core.ReleaseTarget{FileIndex: cand.FileIndex, ExactFile: cand.File}
				res, err = fileChecker.CheckFileArticles(checkCtx, rel.ID, data, target)
			} else {
				return core.UsenetCheckResult{}, core.ErrNotAvailable
			}
			if err != nil {
				return core.UsenetCheckResult{}, err
			}
			res.Cached = false
			res.CheckedAt = r.now().Unix()
			res = r.storeUsenetCheck(scopedUsenetKey(releaseKey, selector), scopedUsenetKey(nzbHash, selector), contentID, res)
		}
		if !r.completeCachedUsenetCheck(pluginID, probe, cand, &res) {
			probeCand := r.publicLegacyCandidate(workCtx, cand)
			res.Probe, res.ProbeError = r.probeCheckedNZB(workCtx, pluginID, cand, probeCand, data)
		}
		return res, nil
	}, nil, releaseFilesWaitBudget(ctx, time.Now(), timeoutMS))
	if err != nil {
		return core.UsenetCheckResult{}, err
	}
	res, _ := raw.(core.UsenetCheckResult)
	if joined {
		res.Cached = true
	}
	return res, nil
}

// probeCheckedNZB uses the same NZB, range reader, prober and cache identity
// as Play. Keep the provider's daily byte accounting and also cap the sum of
// BODY downloads for this probe, including any reads needed to map the file.
func (r *KindResolver) probeCheckedNZB(ctx context.Context, pluginID string, cand, publicCand core.SourceCandidate, data []byte) (*core.MediaProbeResult, string) {
	opener, ok := r.engine.(core.NZBProbeOpener)
	if !ok {
		return nil, "unavailable"
	}
	src := usenetProbeSource(cand)
	publicSrc := usenetProbeSource(publicCand)
	if info, hit := r.cachedSourceProbe(pluginID, publicSrc, "", 0); hit {
		facts := mediaProbeResultFromInfo(info, info.Size)
		return &facts, ""
	}

	pctx, cancel := context.WithTimeout(ctx, plugins.MediaProbeTimeout)
	defer cancel()
	var remaining atomic.Int64
	remaining.Store(mediaProbeMaxDownloadBytes)
	var denied atomic.Bool
	pctx = core.WithMeteredUsenetBody(pctx)
	pctx = core.WithBackgroundBudget(pctx, func(spendCtx context.Context, resource, source string, n int64) error {
		if resource == "bytes" && remaining.Add(-n) < 0 && n > 0 {
			remaining.Add(n)
			denied.Store(true)
			cancel()
			return core.ErrBudgetExhausted
		}
		err := core.SpendBackground(core.InheritBackground(spendCtx, ctx), resource, source, n)
		if err != nil {
			if resource == "bytes" {
				remaining.Add(n)
			}
			if errors.Is(err, core.ErrBudgetExhausted) {
				denied.Store(true)
				cancel()
			}
		}
		return err
	})
	bs, err := kindstream.Open(pctx, src, kindstream.Deps{
		OpenReleaseSource: func(openCtx context.Context, src core.PlayableSource) (core.MediaSource, error) {
			rel, err := releaseFromSource(src, "", "")
			if err != nil {
				return nil, err
			}
			payload, err := ensureNonVideoNZB(data, rel.Target)
			if err != nil {
				return nil, err
			}
			return opener.OpenForProbe(openCtx, rel.ID, payload)
		},
	})
	if err == nil {
		defer func() { _ = bs.Close() }()
		var info *core.MediaInfo
		info, err = kindstream.ProbeByteSource(pctx, bs, r.probeStream)
		if err == nil && info != nil && pctx.Err() == nil {
			r.recordSourceProbe(pctx, pluginID, publicSrc, "", *info)
			if candidateNZBKey(cand) != candidateNZBKey(publicCand) {
				r.recordSourceProbe(pctx, pluginID, src, "", *info)
			}
			facts := mediaProbeResultFromInfo(*info, bs.Size())
			return &facts, ""
		}
	}
	switch {
	case denied.Load():
		return nil, "budget_exhausted"
	case pctx.Err() != nil:
		return nil, usenetProbeError(pctx.Err())
	default:
		return nil, usenetProbeError(err)
	}
}

func usenetProbeError(err error) string {
	switch {
	case errors.Is(err, core.ErrBudgetExhausted):
		return "budget_exhausted"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	default:
		return "unavailable"
	}
}

func (r *KindResolver) lookupSelectedUsenetCheck(releaseKey, nzbHash, contentID, selector string) (core.UsenetCheckResult, bool) {
	if selector == "" {
		return r.lookupUsenetCheck(releaseKey, nzbHash, contentID)
	}
	// A whole-release sample may omit this file. Content IDs also ignore
	// document order and names, so only identical NZBs share a file verdict.
	return r.lookupUsenetCheck(scopedUsenetKey(releaseKey, selector), scopedUsenetKey(nzbHash, selector), "")
}

func (r *KindResolver) lookupUsenetCheck(releaseKey, nzbHash, contentID string) (core.UsenetCheckResult, bool) {
	return r.verdicts().Lookup(r.now(), releaseKey, nzbHash, contentID)
}

func (r *KindResolver) storeUsenetCheck(releaseKey, nzbHash, contentID string, res core.UsenetCheckResult) core.UsenetCheckResult {
	return r.verdicts().Store(r.now(), releaseKey, nzbHash, contentID, res)
}

func (r *KindResolver) recordUsenetPlaybackFailure(releaseKey, nzbHash, contentID string, err error) {
	reason, articleMissing, ok := classifyUsenetPlaybackFailure(err)
	if !ok || (releaseKey == "" && nzbHash == "" && contentID == "") {
		return
	}
	r.verdicts().RecordPlaybackFailure(r.now(), releaseKey, nzbHash, contentID, reason, articleMissing)
}

func classifyUsenetPlaybackFailure(err error) (reason string, articleMissing bool, ok bool) {
	if err == nil ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, stream.ErrClosed) {
		return "", false, false
	}
	// Provider backoff / transient unavailability must not taint the NZB.
	if errors.Is(err, core.ErrSourceUnavailable) || errors.Is(err, core.ErrNotAvailable) {
		return "", false, false
	}
	switch {
	case errors.Is(err, core.ErrArticleMissing), errors.Is(err, stream.ErrIncomplete):
		return "playback_article_missing", true, true
	case errors.Is(err, core.ErrArticleCorrupt), errors.Is(err, stream.ErrCorrupt):
		return "playback_article_corrupt", false, true
	case errors.Is(err, core.ErrArchiveUnstreamable):
		return "playback_archive_unstreamable", false, true
	case errors.Is(err, core.ErrReleaseRejected), errors.Is(err, core.ErrNoUsableFile), stream.IsRejection(err):
		return "playback_release_rejected", false, true
	default:
		return "", false, false
	}
}

func (r *KindResolver) wrapUsenetPlaybackSource(ms core.MediaSource, releaseKey, nzbHash, contentID string) core.MediaSource {
	if ms == nil || (releaseKey == "" && nzbHash == "" && contentID == "") {
		return ms
	}
	record := func(err error) {
		r.recordUsenetPlaybackFailure(releaseKey, nzbHash, contentID, err)
	}
	return wrapObservedMediaSource(ms, record)
}

func wrapObservedMediaSource(ms core.MediaSource, record func(error)) core.MediaSource {
	base := &usenetObservedSource{
		MediaSource: ms,
		record:      record,
	}
	if avs, ok := ms.(core.ArchiveVolumeSource); ok {
		arch := &usenetObservedArchiveSource{
			usenetObservedSource: base,
			avs:                  avs,
		}
		if dr, ok := ms.(core.SourceDeliveryReporter); ok {
			return &usenetObservedArchiveDeliverySource{
				usenetObservedArchiveSource: arch,
				dr:                          dr,
			}
		}
		return arch
	}
	if dr, ok := ms.(core.SourceDeliveryReporter); ok {
		return &usenetObservedDeliverySource{
			usenetObservedSource: base,
			dr:                   dr,
		}
	}
	if cr, ok := ms.(core.ConcurrentRangeReaderAt); ok {
		return &usenetObservedConcurrentSource{
			usenetObservedSource: base,
			cr:                   cr,
		}
	}
	return base
}

type usenetObservedSource struct {
	core.MediaSource
	record func(error)
}

func (s *usenetObservedSource) ReadAt(p []byte, off int64) (int, error) {
	n, err := s.MediaSource.ReadAt(p, off)
	if err != nil {
		s.record(err)
	}
	return n, err
}

func (s *usenetObservedSource) ReadAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	var (
		n   int
		err error
	)
	if cr, ok := s.MediaSource.(core.ContextReaderAt); ok {
		n, err = cr.ReadAtContext(ctx, p, off)
	} else {
		n, err = s.MediaSource.ReadAt(p, off)
	}
	if err != nil {
		s.record(err)
	}
	return n, err
}

func (s *usenetObservedSource) ReadAtProvisional(ctx context.Context, p []byte, off int64) (int, func(context.Context) ([]byte, error), error) {
	pr, ok := s.MediaSource.(core.ProvisionalReaderAt)
	if !ok {
		n, err := s.ReadAtContext(ctx, p, off)
		return n, nil, err
	}
	n, confirm, err := pr.ReadAtProvisional(ctx, p, off)
	if err != nil {
		s.record(err)
	}
	return n, confirm, err
}

func (s *usenetObservedSource) ReadMetadataAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	var (
		n   int
		err error
	)
	if mr, ok := s.MediaSource.(core.MetadataReaderAt); ok {
		n, err = mr.ReadMetadataAtContext(ctx, p, off)
	} else {
		return s.ReadAtContext(ctx, p, off)
	}
	if err != nil {
		s.record(err)
	}
	return n, err
}

func (s *usenetObservedSource) ReadAtPrefetchContext(ctx context.Context, p []byte, off int64) (int, error) {
	var (
		n   int
		err error
	)
	if pr, ok := s.MediaSource.(core.PrefetchReaderAt); ok {
		n, err = pr.ReadAtPrefetchContext(ctx, p, off)
	} else {
		return s.ReadAtContext(ctx, p, off)
	}
	if err != nil {
		s.record(err)
	}
	return n, err
}

func (s *usenetObservedSource) ReadAtAnalysisContext(ctx context.Context, p []byte, off int64) (int, error) {
	var (
		n   int
		err error
	)
	if ar, ok := s.MediaSource.(core.AnalysisReaderAt); ok {
		n, err = ar.ReadAtAnalysisContext(ctx, p, off)
	} else {
		return s.ReadAtPrefetchContext(ctx, p, off)
	}
	if err != nil {
		s.record(err)
	}
	return n, err
}

func (s *usenetObservedSource) BufferedAhead() int64 {
	if bs, ok := s.MediaSource.(core.BufferedSource); ok {
		return bs.BufferedAhead()
	}
	return 0
}

func (s *usenetObservedSource) SetPlaybackRate(bytesPerSecond int64) {
	if ps, ok := s.MediaSource.(core.PlaybackRateSetter); ok {
		ps.SetPlaybackRate(bytesPerSecond)
	}
}
func (s *usenetObservedSource) SetPlaybackDuration(d time.Duration) {
	if ps, ok := s.MediaSource.(core.PlaybackDurationSetter); ok {
		ps.SetPlaybackDuration(d)
	}
}

func (s *usenetObservedSource) SetDamageHandler(handler func(int64, int64) bool) {
	if dr, ok := s.MediaSource.(core.DamageReporter); ok {
		dr.SetDamageHandler(handler)
	}
}

func (s *usenetObservedSource) SetRepairHandler(handler func(core.RepairEvent) core.RepairWindow) {
	if rr, ok := s.MediaSource.(core.RepairReporter); ok {
		rr.SetRepairHandler(handler)
	}
}

func (s *usenetObservedSource) MediaCapWaitKnown() bool {
	if mc, ok := s.MediaSource.(core.MediaCapWaitSource); ok {
		return mc.MediaCapWaitKnown()
	}
	return false
}

func (s *usenetObservedSource) Origin() string {
	if os, ok := s.MediaSource.(core.OriginSource); ok {
		if name := os.Origin(); name != "" {
			return name
		}
	}
	return "Usenet"
}

func (s *usenetObservedSource) MIME() string {
	if ms, ok := s.MediaSource.(core.MIMESource); ok {
		return ms.MIME()
	}
	return ""
}

func (s *usenetObservedSource) ResolvedArchiveMember() bool {
	if rm, ok := s.MediaSource.(core.ResolvedMemberSource); ok {
		return rm.ResolvedArchiveMember()
	}
	return false
}

type usenetObservedDeliverySource struct {
	*usenetObservedSource
	dr core.SourceDeliveryReporter
}

func (s *usenetObservedDeliverySource) SourceDelivery() core.SourceDelivery {
	return s.dr.SourceDelivery()
}

type usenetObservedConcurrentSource struct {
	*usenetObservedSource
	cr core.ConcurrentRangeReaderAt
}

func (s *usenetObservedConcurrentSource) ReadAtConcurrentContext(ctx context.Context, p []byte, off int64) (int, error) {
	n, err := s.cr.ReadAtConcurrentContext(ctx, p, off)
	if err != nil {
		s.record(err)
	}
	return n, err
}

type usenetObservedArchiveDeliverySource struct {
	*usenetObservedArchiveSource
	dr core.SourceDeliveryReporter
}

func (s *usenetObservedArchiveDeliverySource) SourceDelivery() core.SourceDelivery {
	return s.dr.SourceDelivery()
}

type usenetObservedArchiveSource struct {
	*usenetObservedSource
	avs core.ArchiveVolumeSource
}

func (s *usenetObservedArchiveSource) ArchiveVolumes() ([]core.MediaSource, string, string) {
	vols, format, member := s.avs.ArchiveVolumes()
	out := make([]core.MediaSource, len(vols))
	for i, vol := range vols {
		out[i] = wrapObservedMediaSource(vol, s.record)
	}
	return out, format, member
}

// usenetPlaybackFailed reports whether src names a Usenet NZB whose cached
// verdict records a permanent playback failure.
func (r *KindResolver) usenetPlaybackFailed(src core.PlayableSource) bool {
	src = kindstream.NormalizeNZBSource(src)
	if r == nil || src.Release == nil {
		return false
	}
	nzbURL := src.Release.NZBURL
	ref := src.Release.NZBRef
	var indexer, indexerID string
	if src.Release.Candidate != nil {
		if ref == "" {
			ref = src.Release.Candidate.NZBRef
		}
		if nzbURL == "" {
			nzbURL = src.Release.Candidate.NZBURL
		}
		indexer = src.Release.Candidate.Indexer
		indexerID = src.Release.Candidate.IndexerID
	}
	if nzbURL != "" {
		nzbURL = r.stripReleaseAuth(core.Release{
			NZBURL:    nzbURL,
			Indexer:   indexer,
			IndexerID: indexerID,
			Protocol:  core.ProtocolUsenet,
		}).NZBURL
	}
	key := candidateNZBKey(core.SourceCandidate{NZBURL: nzbURL, NZBRef: ref})
	if key == "" {
		return false
	}
	index, name := src.Release.FileIndex, strings.TrimSpace(src.Release.File)
	if cand := src.Release.Candidate; cand != nil {
		if index == nil {
			index = cand.FileIndex
		}
		name = firstNonEmpty(name, cand.File)
	}
	return r.verdicts().PlaybackFailed(r.now(), scopedUsenetKey(key, usenetFileSelector(index, name)), "", "")
}
