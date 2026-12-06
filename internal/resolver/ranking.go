package resolver

import (
	"cmp"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/braedonsaunders/ether/internal/config"
	"github.com/braedonsaunders/ether/internal/core"
)

// The ranking is Radarr's and Sonarr's DownloadDecisionComparer with Ether's
// streaming context in front of it and a few tie-breaks after it
// (docs/quality-ranking.md):
//
//	gates       Only-play fallback tier, accepted audio language, fits the connection
//	standard    quality position, viewer subtitle priority, revision, custom format score, preferred
//	            protocol, soft source-delivery hint, indexer priority, seeders
//	            and peers (torrents) or age (Usenet), size
//	tie-breaks  played fine recently, indexer reliability, a single episode
//	            over a season pack
//
// Sonarr's season-pack, episode-count and first-episode keys are left out:
// Sonarr prefers packs because it downloads whole seasons, while Ether
// streams one episode. A pack competes with single-episode releases like
// any release, and its total size, which is not the episode's, never
// compares. Source routing (routing.go) then puts the fastest-starting
// source first among releases this order leaves equivalent, packs
// included.

// rankKeys are a candidate's standard comparer keys.
type rankKeys struct {
	sourceBand  int     // priority band when any Stremio add-on keeps its own order: lower first
	addonOrder  int     // 1-based position in the add-on's response when UseAddonOrder is on; 0 otherwise
	position    int     // place in the quality order: higher is better, 0 unlisted
	height      int     // graded height (a starved or upscaled release one step down)
	revision    int     // Proper/Repack, when the profile prefers revisions
	protocol    bool    // the owner's preferred source protocol
	pack        bool    // a season pack streamed for one episode
	priority    int     // indexer priority: lower is better
	torrent     bool    // a torrent (seeders and peers compare)
	usenet      bool    // a Usenet post (age compares)
	seeders     float64 // round(log10(seeders))
	peers       float64 // round(log10(peers))
	age         float64 // CompareAgeIfUsenet's bucket
	hasAge      bool
	size        float64 // size in 200 MB steps
	reliability float64 // learned indexer grab success
}

// compareCandidates reports whether a ranks before b.
func compareCandidates(a, b candidate) bool {
	// Shared names never outrank evidence identifying the requested show.
	if a.identityWeak != b.identityWeak {
		return !a.identityWeak
	}
	// Releases with confirmed required audio languages always precede releases
	// whose audio tracks still require media-probe verification.
	if a.audioUnverified != b.audioUnverified {
		return !a.audioUnverified
	}
	if a.trackPreference != b.trackPreference {
		return a.trackPreference > b.trackPreference
	}
	// A file the owner already has plays before any release Ether would
	// fetch, whatever their qualities (Resolver.PreferLocalFiles).
	if a.localFirst != b.localFirst {
		return a.localFirst
	}
	// Soft profile preferences precede the ordinary quality comparer.
	if a.belowScore != b.belowScore {
		return !a.belowScore
	}
	if a.belowScore && a.counted != b.counted {
		return a.counted > b.counted
	}
	if a.fallback != b.fallback {
		return !a.fallback
	}
	// Unlisted lower qualities still prefer the closest resolution.
	if a.fallback && b.fallback && a.keys.height != b.keys.height {
		return a.keys.height > b.keys.height
	}
	// Gates.
	if a.policy.Fallback != b.policy.Fallback {
		return a.policy.Fallback < b.policy.Fallback
	}
	if a.langOK != b.langOK {
		return a.langOK
	}
	if a.bandwidth != b.bandwidth {
		return a.bandwidth > b.bandwidth
	}
	// Source bands and add-on order (when any Stremio add-on keeps its own
	// result order, each such add-on forms its own priority band and keeps its
	// response order inside that band).
	x, y := a.keys, b.keys
	if x.sourceBand != y.sourceBand {
		return x.sourceBand < y.sourceBand
	}
	if x.addonOrder > 0 && y.addonOrder > 0 {
		if x.addonOrder != y.addonOrder {
			return x.addonOrder < y.addonOrder
		}
		return !x.pack && y.pack
	}
	// Radarr/Sonarr.
	if x.position != y.position {
		return x.position > y.position
	}
	if a.subtitlePriority != b.subtitlePriority {
		return a.subtitlePriority
	}
	if x.revision != y.revision {
		return x.revision > y.revision
	}
	if a.cf != b.cf {
		return a.cf > b.cf
	}
	if a.rangeFit != b.rangeFit {
		return a.rangeFit > b.rangeFit
	}
	if x.protocol != y.protocol {
		return x.protocol
	}
	if a.langRank == b.langRank && a.delivery != b.delivery {
		return a.delivery > b.delivery
	}
	if x.priority != y.priority {
		return x.priority < y.priority
	}
	if x.torrent && y.torrent {
		if x.seeders != y.seeders {
			return x.seeders > y.seeders
		}
		if x.peers != y.peers {
			return x.peers > y.peers
		}
	}
	if x.usenet && y.usenet && x.hasAge && y.hasAge && x.age != y.age {
		return x.age > y.age
	}
	// A pack's size is the whole season's, so it compares with no
	// single-episode release.
	if x.pack == y.pack && x.size != y.size {
		return x.size > y.size
	}
	// Tie-breaks.
	if a.identityConflict != b.identityConflict {
		return !a.identityConflict
	}
	if a.verified != b.verified {
		return a.verified
	}
	if x.reliability != y.reliability {
		return x.reliability > y.reliability
	}
	// With nothing else to tell them apart, the single-episode release
	// goes first: it is the episode's own file, not a season to open.
	return !x.pack && y.pack
}

// rankContext is what the keys read besides the release.
type rankContext struct {
	profile           core.QualityProfile
	title             *core.Title
	now               time.Time
	preferSource      string // the owner's source preference: PreferUsenet, PreferDebrid or "" for none
	preferRevision    bool
	preferLocal       bool            // the owner plays granted local files first (Resolver.PreferLocalFiles)
	priority          map[string]int  // indexer id → priority
	addonOrder        map[string]bool // indexer id → keep add-on result order
	sourceBand        map[string]int  // indexer id → priority band (nil when no source uses add-on order)
	defaultSourceBand int             // band for sources outside cfg.Indexers
	reliability       func(indexer string) float64
}

// computeSourceBands partitions enabled indexers into priority bands whenever
// at least one enabled Stremio add-on keeps its own result order.
//
// Walking enabled indexers in ascending Priority order (ties keep config slice
// order): each Stremio add-on with UseAddonOrder gets its own band, while
// contiguous profile-ranked sources share a band so they still compete by
// quality profile. When no enabled Stremio add-on uses UseAddonOrder, every
// band is 0 and ranking is unchanged.
func computeSourceBands(indexers []config.Indexer) (addonOrder map[string]bool, bands map[string]int, defaultBand int) {
	type entry struct {
		id         string
		priority   int
		idx        int
		addonOrder bool
	}
	var enabled []entry
	anyAddonOrder := false
	for i, ix := range indexers {
		if !ix.Enabled || ix.ID == "" {
			continue
		}
		ao := ix.IsStremio() && ix.UseAddonOrder
		if ao {
			anyAddonOrder = true
		}
		enabled = append(enabled, entry{
			id:         ix.ID,
			priority:   ix.Priority,
			idx:        i,
			addonOrder: ao,
		})
	}
	if !anyAddonOrder {
		return nil, nil, 0
	}
	slices.SortFunc(enabled, func(a, b entry) int {
		if c := cmp.Compare(a.priority, b.priority); c != 0 {
			return c
		}
		return cmp.Compare(a.idx, b.idx)
	})
	addonOrder = make(map[string]bool)
	bands = make(map[string]int, len(enabled))
	band := -1
	lastWasProfile := false
	for _, e := range enabled {
		if e.addonOrder {
			band++
			addonOrder[e.id] = true
			bands[e.id] = band
			lastWasProfile = false
		} else {
			if !lastWasProfile {
				band++
				lastWasProfile = true
			}
			bands[e.id] = band
		}
	}
	// Sources not in cfg.Indexers (plugin source rows arrive in it, in the
	// one search order, but a release can still name a source the list
	// does not: a plugin installed since the last config push) join the
	// trailing profile band, or sit in a band after the last add-on-ordered
	// source.
	if lastWasProfile {
		defaultBand = band
	} else {
		defaultBand = band + 1
	}
	return addonOrder, bands, defaultBand
}

// keysFor computes a candidate's comparer keys.
func keysFor(rel core.Release, starved bool, rc rankContext) rankKeys {
	info := rel.Info
	k := rankKeys{height: gradedHeight(info.Height, starved)}
	if rc.sourceBand != nil {
		if b, ok := rc.sourceBand[rel.IndexerID]; ok {
			k.sourceBand = b
		} else {
			k.sourceBand = rc.defaultSourceBand
		}
	}
	if rc.addonOrder[rel.IndexerID] {
		k.addonOrder = rel.SourceOrder
	}
	k.position = core.QualityPosition(rc.profile.QualityOrder, info, k.height)
	if rc.preferRevision {
		k.revision = revisionRank(info)
	}
	if rc.preferSource != "" {
		k.protocol = sourceName(protocolOf(rel)) == rc.preferSource
	}
	if rc.title != nil && (rc.title.Type == core.TypeEpisode || rc.title.Key.Kind() == core.KindEpisode) {
		k.pack = info.FullSeason
	}
	if p, ok := rc.priority[rel.IndexerID]; ok {
		k.priority = p
	}
	switch rel.Protocol {
	case core.ProtocolTorrent:
		k.torrent = true
		k.seeders = log10Rounded(rel.Seeders)
		k.peers = log10Rounded(rel.Peers)
	case core.ProtocolUsenet:
		k.usenet = true
		if !rel.PubDate.IsZero() {
			k.hasAge = true
			k.age = usenetAgeScore(rel.PubDate, rc.now)
		}
	}
	const step = 200 << 20
	k.size = math.Round(float64(rel.Size) / step)
	if rc.reliability != nil {
		k.reliability = rc.reliability(rel.Indexer)
	}
	return k
}

// gradedHeight is the height a release ranks at: one resolution step down
// for a release below its bitrate floor or a presumed upscale.
func gradedHeight(h int, starved bool) int {
	if !starved {
		return h
	}
	switch {
	case h >= 2160:
		return 1080
	case h >= 1080:
		return 720
	case h >= 720:
		return 480
	}
	return h
}

// revisionRank is Quality.Revision for ordering: a Proper or Repack outranks
// the original release of the same quality.
func revisionRank(info core.ReleaseInfo) int {
	if info.Proper || info.Repack {
		return 1
	}
	return 0
}

// usenetAgeScore is CompareAgeIfUsenet's bucket: newer is higher.
func usenetAgeScore(pub, now time.Time) float64 {
	hours := now.Sub(pub).Hours()
	days := math.Floor(hours / 24)
	switch {
	case hours < 1:
		return 1000
	case hours <= 24:
		return 100
	case days <= 7:
		return 10
	}
	return -math.Round(math.Log10(days))
}

func log10Rounded(n int) float64 {
	if n <= 0 {
		return 0
	}
	return math.Round(math.Log10(float64(n)))
}

// preferredSource is the owner's explicit source preference, which stands
// in for a Radarr/Sonarr delay profile's preferred protocol: PreferUsenet,
// PreferDebrid, or "" for automatic.
func preferredSource(mode string) string {
	switch m := strings.ToLower(strings.TrimSpace(mode)); m {
	case PreferUsenet, PreferDebrid:
		return m
	}
	return ""
}

// prioritizeOwnerTracks restores audio preference after soft quality and
// delivery promotions, keeping identity and required-audio checks first.
func prioritizeOwnerTracks(cands []candidate) { prioritizeOwnerTracksAt(cands, 0) }

// prioritizeOwnerTracksAt is prioritizeOwnerTracks for a request that declared
// an explicitly declared height cap (preferred >= 720, see declaredHeight): a
// copy at that height keeps its place ahead of taller copies, whatever their
// track preference, unless it is known to lack the wanted audio.
func prioritizeOwnerTracksAt(cands []candidate, preferred int) {
	if len(cands) < 2 || !slices.ContainsFunc(cands[1:], func(c candidate) bool {
		return c.trackPreference != cands[0].trackPreference
	}) {
		return
	}
	atPreferred := func(c candidate) bool {
		return preferred >= 720 && !c.audioKnownWrong && c.rel.Info.Height >= 720 && c.rel.Info.Height <= preferred
	}
	slices.SortStableFunc(cands, func(a, b candidate) int {
		if a.identityWeak != b.identityWeak {
			if a.identityWeak {
				return 1
			}
			return -1
		}
		if a.audioUnverified != b.audioUnverified {
			if a.audioUnverified {
				return 1
			}
			return -1
		}
		if atPreferred(a) != atPreferred(b) {
			if atPreferred(a) {
				return -1
			}
			return 1
		}
		// A copy below the profile's floor never outranks one that meets it.
		if a.fallback != b.fallback {
			if a.fallback {
				return 1
			}
			return -1
		}
		return cmp.Compare(b.trackPreference, a.trackPreference)
	})
}

func samePreferenceTier(a, b candidate) bool {
	return sameProfilePreferenceTier(a, b) && a.subtitlePriority == b.subtitlePriority
}

// weakerTrackPreference reports when playback history would undo a current
// track preference. Subtitle priority applies within the same quality group.
func weakerTrackPreference(played, lead candidate) bool {
	if played.trackPreference != lead.trackPreference {
		return played.trackPreference < lead.trackPreference
	}
	return played.keys.position == lead.keys.position && sameProfilePreferenceTier(played, lead) &&
		lead.subtitlePriority && !played.subtitlePriority
}

func sameProfilePreferenceTier(a, b candidate) bool {
	return a.rangeFit == b.rangeFit && a.videoPenalty == b.videoPenalty && a.audioPenalty == b.audioPenalty && a.trackPreference == b.trackPreference && a.audioUnverified == b.audioUnverified && a.localFirst == b.localFirst && a.belowScore == b.belowScore && a.fallback == b.fallback &&
		(!a.belowScore || a.counted == b.counted) && (!a.fallback || a.keys.height == b.keys.height)
}

// grantedLocalFile reports a release a source plugin serves from a folder the
// owner granted it (the plugin:<id>:file:<path> GUID), as opposed to a
// stream or download it found elsewhere.
func grantedLocalFile(rel core.Release) bool {
	if rel.Protocol == "direct" && strings.HasPrefix(rel.GUID, "arr-file:") {
		return true
	}
	rest, ok := strings.CutPrefix(rel.GUID, "plugin:")
	return ok && rel.Protocol == "direct" && strings.Contains(rest, ":file:")
}

// localFirst reports a candidate PreferLocalFiles plays first: a granted local
// file outside every Never-play fallback tier, in an accepted audio language.
func localFirst(rc rankContext, rel core.Release, policyFallback int, langOK bool) bool {
	return rc.preferLocal && grantedLocalFile(rel) && policyFallback == 0 && langOK
}

// declaredHeight is the height cap the client explicitly declared, 0 when the
// preferred source height is only a default.
func declaredHeight(caps core.ClientCaps) int {
	if caps.ExplicitMaxHeight && caps.PreferredSourceHeight >= 720 {
		return caps.PreferredSourceHeight
	}
	return 0
}
