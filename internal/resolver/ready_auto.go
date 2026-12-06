package resolver

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/vault"
)

// resolveReadyAuto checks sources already known for this title before waiting
// for discovery. Candidates still pass the normal profile and identity gates.
// A probe proves compatibility, but only cached or verified sources get an
// admission attempt here. A failed attempt falls through to live discovery.
func (s *Service) resolveReadyAuto(ctx context.Context, req core.ResolveRequest, search core.SearchRequest, profile core.QualityProfile, prepared *core.Resolution, library, feed []core.Release, trace *Trace) *core.Resolution {
	if !playbackSearch(ctx) || trace.Speculative || !core.IsAutoVersionSelector(req.Prefer) || req.PreferredOnly ||
		req.Client.Download || req.Client.BroadcastBitrateKbps > 0 || core.DiscNavigation(ctx) ||
		channelAvailabilityCheck(ctx) {
		return nil
	}
	selection, hasSelection := core.PlaybackSourceDecision(ctx)
	if hasSelection && (selection.Options.AudioStream >= 0 || selection.Options.SubtitleStream >= 0 ||
		(!selection.Options.DirectPlay && !selection.Options.DirectStream)) {
		return nil
	}
	cached, hasSearch := s.peekSearchCacheFor(search)
	mobile := mobileAuto(req.Client)
	// Give mobile Auto a current ranked pool before a ready source can win.
	if mobile && !hasSearch {
		return nil
	}
	pool := slices.Concat(library, feed, cached)
	if prepared != nil {
		pool = withRelease(pool, prepared.Release)
		pool = append(pool, prepared.Alternates...)
	}
	if len(pool) == 0 {
		return nil
	}
	if len(library)+len(feed) != 0 || prepared != nil {
		pool = s.normalizeSearchResults(search, pool)
	}
	seen := make(map[string]bool, len(pool))
	pool = slices.DeleteFunc(pool, func(r core.Release) bool {
		duplicate := seen[r.ID]
		seen[r.ID] = true
		return duplicate
	})
	attempt, cancel := context.WithTimeout(ctx, 600*time.Millisecond)
	defer cancel()
	core.NotePrivate(ctx, pool)
	// A vault name can still need the same independent title confirmation
	// as a live result. Spend only the local admission budget on that lookup.
	if s.releaseTitleIDs != nil && releaseTitleLastResortAllowed(ctx, req) {
		var aliases []core.Release
		rcfg, lang := s.resolverCfg(), s.catalogLanguage()
		for _, r := range pool {
			if vault.KeyOf(r) == "" && (prepared == nil || r.ID != prepared.Release.ID) {
				continue
			}
			if strings.HasPrefix(rejectIdentity(r, req.Title, search, lang), "title mismatch") &&
				s.titleMismatchIdentityOnly(r, req.Title, search, lang) &&
				s.titleMismatchPolicyOK(r, req.Title, profile, rcfg, req, false) {
				if info, ok := s.probedMediaFor(r); ok && info.Video() != nil {
					aliases = append(aliases, r)
				}
			}
		}
		if len(aliases) > 0 {
			lookup, cancelLookup := context.WithTimeout(attempt, 150*time.Millisecond)
			s.prepareReleaseTitlesLastResort(lookup, req.Title, search, aliases)
			cancelLookup()
		}
	}
	local := *trace
	ranked, _, err := s.rankCandidatesLocal(core.WithLocalResponse(attempt), req, search, profile, pool, &local, "", false)
	if err != nil {
		return nil
	}
	favorRequestedSource(ranked, req.Client)
	prioritizeOwnerTracksAt(ranked, req.Client.PreferredSourceHeight)
	preferReadyCopy := !mobile && s.preferReadyVelaVideoCopy(ctx, req, ranked, &local)
	var baseline candidate
	if prepared != nil {
		baseline.rel = prepared.Release
		if i := slices.IndexFunc(ranked, func(c candidate) bool { return c.rel.ID == prepared.Release.ID }); i >= 0 {
			baseline = ranked[i]
		}
	}
	videoOff, _ := s.transcodeSettingsFor(req.Client)
	var ready []int
	for i, c := range ranked {
		if mobile && (c.keys.position != ranked[0].keys.position || c.keys.height != ranked[0].keys.height) {
			break
		}
		if attempt.Err() != nil {
			return nil
		}
		if c.fallback || c.belowScore || c.identityWeak || c.identityConflict || c.audioUnverified ||
			!c.langOK || c.policy.Fallback > 0 || c.rel.OpensOnDemand() {
			continue
		}
		isPrepared := prepared != nil && prepared.Release.ID == c.rel.ID && len(prepared.NZB) > 0
		if !isPrepared && prepared != nil && (c.rel.Info.Edition != baseline.rel.Info.Edition ||
			c.trackPreference < baseline.trackPreference) {
			continue
		}
		if !isPrepared && !c.verified && !s.candidateKnownCached(c) && vault.KeyOf(c.rel) == "" {
			continue
		}
		probe, ok := c.media, c.videoProbed
		if !ok && preferReadyCopy && c.knownVideoCopy() {
			// A known-cached release can be tried before discovery using
			// its existing compatibility estimate. Open still probes the
			// actual media before choosing delivery.
			probe = estimateVariantInfo(req.Title, sizedForEpisode(c.rel), nil)
		}
		video := probe.Video()
		if video == nil || video.Codec == "" ||
			profile.MinHeight > 0 && max(video.Height, core.ResolutionTier(video.Width, video.Height)) < profile.MinHeight {
			continue
		}
		if selection.Decide != nil {
			d := selection.Decide(probe, &core.Resolution{Release: c.rel, Title: req.Title.Key})
			// An estimate can earn a ready attempt by confirming a copy.
			// Measured media can also start with an allowed encode.
			if d.Kind == "" || (videoOff || !ok) && d.EncodesVideo(probe) ||
				d.Kind == core.DecisionDirectPlay && !selection.Options.DirectPlay ||
				d.VideoCopy && d.Kind != core.DecisionDirectPlay && !selection.Options.DirectStream {
				continue
			}
		} else if videoOff && c.videoPenalty != 0 {
			continue
		}
		ready = append(ready, i)
		if isPrepared || len(ready) >= 4 {
			break
		}
	}
	for _, i := range ready {
		var payload []byte
		if c := ranked[i]; prepared != nil && c.rel.ID == prepared.Release.ID && len(prepared.NZB) > 0 {
			ct := &local.Candidates[c.trace]
			ct.HealthChecked, ct.Healthy = prepared.HealthVerified, prepared.HealthVerified
			payload = prepared.NZB
		} else {
			winner, data, err := s.validateCandidates(attempt, ranked[i:i+1], &local, 1)
			if err != nil || winner != 0 || attempt.Err() != nil {
				continue
			}
			payload = data
		}
		*trace = local
		trace.Discovery = append(trace.Discovery, DiscoveryTrace{Path: "ready-local", Count: len(ready)})
		res := s.acceptResolution(ctx, req.Title.Key, ranked, i, payload, trace)
		res.SelectionDetail = "Auto started the highest-ranked eligible source ready before live discovery finished"
		return res
	}
	return nil
}
