package stream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/braedonsaunders/ether/internal/archive"
	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/debuggate"
	"github.com/braedonsaunders/ether/internal/logredact"
	"github.com/braedonsaunders/ether/internal/nzb"
	"github.com/braedonsaunders/ether/internal/releaseparse"
	"github.com/braedonsaunders/ether/internal/vault"
)

var errEOF = io.EOF

// release is the engine's state for one NZB: its posted files with their
// indexes, and the plan (layout of the main video), built once.
type release struct {
	feedbackID   string
	liveArticles atomic.Uint64
	missingEpoch atomic.Uint64
	feedbackMu   sync.Mutex // orders health writes from concurrent reads

	saved       *vault.Layout
	e           *Engine
	digest      string
	doc         *nzb.NZB
	files       []*postedFile
	postings    []*postedFile        // one representative per compatible layout, in file order
	postingReps []int                // original file index to representative index
	targetFiles map[*postedFile]bool // resolver-selected episode view, when opening from the vault
	checkNames  map[string]*postedFile
	archives    atomic.Pointer[archivePlan]

	partSize atomic.Int64 // first learned uniform part size, shared default

	refs    int                 // guarded by e.mu
	unused  time.Time           // when refs last fell to zero, guarded by e.mu
	trimmed bool                // guarded by e.mu; this instance can never publish again
	aliases map[string]struct{} // external IDs, guarded by e.mu

	// infoMu guards the nzb files' Name, Info and Obfuscated: identifying
	// obfuscated files (plan build, under planGate) rewrites them while health
	// checks and PAR2 lookups of the same release read them.
	infoMu sync.RWMutex

	discRecovery   atomic.Pointer[disc] // analysed layout recovered from a legacy vault plan
	planGate       chan struct{}
	plan           *plan
	planErr        error       // permanent rejection, cached
	invalidatePlan atomic.Bool // a persistent layout failed; rebuild on the next open

	// namedMu serialises NameFiles; named is its result, kept so a later
	// fetch of the same pack never probes its articles again.
	namedMu sync.Mutex
	named   []byte

	p2           par2State
	repairMu     sync.Mutex
	repair       *repairSession
	rarPasswords archive.RARPasswordCache
}

// Keep corrected slots outside the legacy listed and grown slot ranges.
func initialSegmentBase(doc *nzb.NZB) int {
	if doc.MetaValue(nzb.MetaCorrectedSegmentNumbers) != "" {
		return 1 << 35
	}
	if doc.MetaValue(nzb.MetaCorrectedPartCounts) != "" {
		return 1 << 34
	}
	return 0
}

func newRelease(e *Engine, digest string, doc *nzb.NZB) *release {
	r := &release{e: e, digest: digest, doc: doc, planGate: make(chan struct{}, 1)}
	r.postingReps = nzb.RepostRepresentatives(doc.Files)
	base := initialSegmentBase(doc)
	for i, f := range doc.Files {
		pf := newPostedFile(i, f, base, r.partSize.Load)
		base += pf.numSlots() + 1
		r.files = append(r.files, pf)
		if r.postingReps[i] == i {
			r.postings = append(r.postings, pf)
		}
	}
	r.indexArticleCheckNames()
	r.archivePlanLocked()
	return r
}

func (r *release) notePartSize(pf *postedFile) {
	if p := pf.learnedPartSize(); p > 0 {
		r.partSize.CompareAndSwap(0, p)
	}
}

func (r *release) stableFileName(pf *postedFile) string {
	r.infoMu.RLock()
	defer r.infoMu.RUnlock()
	return pf.file.StableName()
}

// hasRenamedFilesLocked reports whether any file in r.doc has a Name different
// from its original SubjectName (requires r.infoMu held).
func (r *release) hasRenamedFilesLocked() bool {
	for _, f := range r.doc.Files {
		if orig := f.OriginalName(); orig != "" && f.Name != orig {
			return true
		}
	}
	return false
}

// hasReusablePlan checks for an already settled layout without waiting
// behind a running build. A cached layout can use the ordinary health budget.
func (r *release) hasReusablePlan() bool {
	select {
	case r.planGate <- struct{}{}:
		defer func() { <-r.planGate }()
		return !r.invalidatePlan.Load() && (r.plan != nil || r.planErr != nil)
	default:
		return false
	}
}

// ensurePlan builds the plan once. Rejections (compressed, encrypted, no
// playable file ...) are cached; transient errors are retried by the next
// caller.
func (r *release) ensurePlan(ctx context.Context, prio core.Priority, cacheID string) (*plan, error) {
	return r.ensurePlanWithCandidate(ctx, prio, cacheID, nil)
}

// ensurePlanWithCandidate announces the first identified candidate before
// reading its archive layout. Health checks can inspect its articles while
// planning continues. The callback must not block or call back into planning.
func (r *release) ensurePlanWithCandidate(ctx context.Context, prio core.Priority, cacheID string, ready func([]*postedFile)) (*plan, error) {
	// Opening reads headers too: let them find another listing's copy.
	r.e.registerHomes(ctx, r, cacheID)
	select {
	case r.planGate <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-r.planGate }()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.invalidatePlan.Swap(false) {
		r.plan, r.planErr = nil, nil
	}
	if r.plan != nil {
		if r.plan.layout() == nil {
			return nil, fmt.Errorf("stream: %s has no layout: %w", r.plan.name, ErrCorrupt)
		}
		if ready != nil {
			ready(r.plan.vols)
		}
		return r.plan, nil
	}
	if r.planErr != nil {
		return nil, r.planErr
	}
	probeOnly := ctx.Value(probeOpenKey{}) == true
	b := &builder{e: r.e, rel: r, prio: prio, fo: fetchOpts{cacheID: cacheID, noRepair: probeOnly}, candidateReady: ready}
	if r.saved != nil && len(r.doc.Meta[nzb.MetaRuntimeExcluded]) == 0 {
		p, err := b.restore(ctx, r.saved)
		if err != nil {
			return nil, err
		}
		if p != nil && p.layout() != nil {
			// Layouts learned before disc feature planning remember the one ISO,
			// VOB or M2TS member that used to be exposed as ordinary playback.
			// Restoring that member bypasses build, so neither the image nor its
			// VIDEO_TS/BDMV companions can be expanded to the authored feature.
			// Re-list only these legacy disc-shaped layouts; ordinary video vault
			// records retain their fast restore path.
			if !isRestoredDiscCandidate(p) && !b.undersizedRestoredVideo(p) {
				r.plan = p
				if ready != nil {
					ready(p.vols)
				}
				if debuggate.Enabled(ctx, r.e.log) {
					r.e.log.Debug("stream: restored saved plan", "release_ref", logredact.Fingerprint(cacheID), "kind", p.kind, "size", p.size, "volumes", len(p.vols))
				}
				return p, nil
			}
			if debuggate.Enabled(ctx, b.e.log) {
				b.e.log.Debug("replanning legacy vault disc layout", "kind", p.kind)
			}
		}
		r.saved = nil
	}
	p, err := b.build(ctx)
	if probeOnly && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err == nil && (p == nil || p.layout() == nil) {
		err = fmt.Errorf("stream: planner returned no layout: %w", ErrCorrupt)
	}
	if err != nil {
		if IsRejection(err) && ctx.Err() == nil && !probeOnly {
			r.planErr = err
		}
		return nil, err
	}
	r.plan = p
	return p, nil
}

// builder builds a plan: it picks the main video and maps it.
type builder struct {
	e              *Engine
	rel            *release
	prio           core.Priority
	fo             fetchOpts
	candidateReady func([]*postedFile)
	// budget is the header byte budget of an archive listing (nil outside one);
	// the parallel RAR scan charges it in volume order.
	budget             *atomic.Int64
	rarSpeculativeLeft int64
	// rarFellBack and rarParallelBytes report the last parallel RAR scan: it hit
	// its byte ceiling and the serial scan ran instead, and the bytes it read.
	rarFellBack      bool
	rarParallelBytes int64
	// missingOpaqueHeadSet is the leading RAR set when identification observed
	// a separate provider miss for an opaque file. Its volume is unknown.
	missingOpaqueHeadSet string
	// Opaque files may be reconsidered after a PAR2 lookup or another probe
	// wave. Keep confirmed head misses and tail numbering results for this build.
	missingProbeHeads map[*postedFile]error
	probedTailNumbers map[slotRef]int
	// memberISOs are the other disc images of the archive planFor just planned,
	// the further discs of a multi-disc release.
	memberISOs        []*plan
	flatBluRay        *discFolder
	flatBluRayStreams map[*postedFile]string
	rarLayoutInvalid  func()
	rarLayoutValidate func(context.Context, *archive.Member) error
}

// candidate is something that may hold the main video (or non-video target).
type candidate struct {
	kind        nzb.Kind // KindVideo, KindRAR, KindSevenZip, KindZIP, KindSplit, or KindOther for rawNonVideo
	files       []*postedFile
	set         *nzb.Set
	bytes       int64
	rawNonVideo bool
	matchRank   int
	stereo      bool
}

func (b *builder) build(ctx context.Context) (_ *plan, err error) {
	buildStart := debuggate.Start(ctx, b.e.log)
	if !buildStart.IsZero() {
		defer func() {
			b.logBuildPhase("verdict", buildStart, err)
		}()
	}
	hint, nonVideo := b.rel.doc.NonVideoHint()
	cands := b.candidates(b.rel.files)
	if err := b.listedRARGap(cands); err != nil {
		return nil, err
	}
	menuNavigation := core.DiscNavigation(ctx)
	// A menu may need PAR2 descriptions to recover authored paths, while an
	// archive planner independently reads the RAR directory. Start the small
	// index immediately so named releases pay max(index, listing) rather than
	// index+listing, and obfuscated releases simply join the same flight when
	// identification needs it.
	var menuIndex sync.WaitGroup
	if menuNavigation {
		if index := b.rel.par2IndexFile(); index != nil {
			menuIndex.Add(1)
			go func() {
				defer menuIndex.Done()
				b.rel.loadPar2(ctx, b.prio, b.fo, index)
			}()
		}
	}
	defer menuIndex.Wait()
	if !hint.ExplicitFile && b.shouldProbe(cands) {
		if debuggate.Enabled(ctx, b.e.log) {
			b.e.log.Debug("stream: probing obfuscated release", "release_ref", logredact.Fingerprint(b.fo.cacheID), "files", len(b.rel.files), "candidates", len(cands))
		}
		scanStart := debuggate.Start(ctx, b.e.log)
		err := b.identifyObfuscated(ctx)
		b.logBuildPhase("archive identification", scanStart, err)
		if err != nil {
			if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
				return nil, fmt.Errorf("%w: %w", core.ErrSourceLayoutUnknown, err)
			}
			return nil, err
		}
		cands = b.candidates(b.rel.files)
		if len(cands) > 0 && cands[0].kind == nzb.KindVideo && len(cands[0].files) == 1 {
			if err := b.recoverPostedDiscNames(ctx, cands[0].files[0]); err != nil {
				return nil, err
			}
			cands = b.candidates(b.rel.files)
		}
	}
	if len(cands) == 0 {
		return nil, fmt.Errorf("%w: nothing recognisable among %d files", ErrNoPlayableFile, len(b.rel.files))
	}
	if !nonVideo {
		b.recoverFlatBluRay(ctx, cands)
		cands = b.playbackCandidates(cands)
	}
	if len(cands) == 0 {
		return nil, ErrNoPlayableFile
	}
	// A season held in archives (an nzb.MetaEpisode hint) may list the sets
	// of other episodes too: one of them being broken or protected says
	// nothing about the wanted episode's set, so every set is tried.
	_, hinted := b.rel.doc.EpisodeHint()
	_, movieHinted := b.rel.doc.MovieHint()
	hinted = hinted || movieHinted || (nonVideo && !hint.ExplicitFile)
	hinted = hinted && len(cands) > 1
	if !hinted {
		if err := b.archiveGap(cands[0]); err != nil {
			return nil, err
		}
	}
	if !hinted && !nonVideo && len(archiveAlternates(cands, cands[0])) == 0 {
		if err := b.checkCachedRAR(ctx, cands[0]); err != nil {
			return nil, err
		}
	}
	var firstErr error
	triedAlternates := make(map[*nzb.Set]bool)
	regrouped := false
	for i := 0; i < len(cands); i++ {
		c := cands[i]
		if triedAlternates[c.set] {
			continue
		}
		b.memberISOs = nil
		scanStart := debuggate.Start(ctx, b.e.log)
		p, err := b.planComplete(ctx, c)
		if IsRejection(err) && c.set != nil && !c.set.Fallback {
			for _, alt := range archiveAlternates(cands, c) {
				if ctx.Err() != nil {
					break
				}
				triedAlternates[alt.set] = true
				b.memberISOs = nil
				alternatePlan, alternateErr := b.planComplete(ctx, alt)
				if alternateErr == nil {
					p, err = alternatePlan, nil
					break
				}
				if !IsRejection(alternateErr) {
					err = alternateErr
					break
				}
			}
		}
		if c.kind.IsArchive() {
			b.logBuildPhase("archive scan", scanStart, err)
		}
		if err == nil && !nonVideo && isISOName(p.name) {
			// A disc image, plain, split or inside an archive: play its
			// main feature, not the image. Further discs of the release join it.
			p, err = b.expandISO(ctx, p, b.isoSiblings(cands, i))
		}
		if err == nil {
			if !nonVideo && p.disc == nil && p.kind == kindPlain && len(p.vols) == 1 {
				if member := b.flatBluRayStreams[p.vols[0]]; member != "" {
					b.attachDiscFolder(ctx, p, member, b.flatBluRay)
				} else {
					b.attachPostedDisc(ctx, p)
				}
			}
			if !nonVideo && !menuNavigation && p.disc != nil && p.disc.folder != nil {
				p, err = b.expandDiscFolder(ctx, p.disc)
				if err != nil {
					return nil, err
				}
			}
			if !buildStart.IsZero() {
				b.e.log.Debug("stream plan",
					"release_ref", logredact.Fingerprint(b.fo.cacheID),
					"kind", p.kind,
					"size", p.size,
					"volumes", len(p.vols),
					"candidates", len(cands),
					"candidate_index", i,
					"duration", time.Since(buildStart),
				)
			}
			// A PAR2 index already loaded (obfuscated post, or a health
			// check reading it alongside) checks the first volume now; the
			// head is in memory. Open never waits for PAR2.
			if !menuNavigation {
				if err := b.rel.verifyPar2(ctx, p, b.prio, b.fo, false); err != nil {
					return nil, err
				}
			}
			return p, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if !regrouped && c.kind == nzb.KindRAR && len(c.files) == 1 && errors.Is(err, archive.ErrMissingVolume) {
			if ok, rerr := b.regroupSingleRARs(ctx, cands); rerr != nil {
				return nil, rerr
			} else if ok {
				regrouped = true
				cands = b.playbackCandidates(b.candidates(b.rel.files))
				firstErr = nil
				i = -1
				continue
			}
		}
		// Only fall through to smaller candidates when this one simply had
		// no video; a broken or protected main archive rejects the release.
		if !errors.Is(err, ErrNoPlayableFile) {
			if !hinted || !IsRejection(err) {
				return nil, err
			}
			// Report the set's real fault over another set's "no such
			// episode" when nothing plays.
			if firstErr == nil || errors.Is(firstErr, ErrNoPlayableFile) {
				firstErr = err
			}
			if debuggate.Enabled(ctx, b.e.log) {
				b.e.log.Debug("stream: candidate rejected; trying next", "release_ref", logredact.Fingerprint(b.fo.cacheID), "candidate_index", i, "kind", c.kind, "outcome", logredact.ErrorKind(err))
			}
			continue
		}
		if firstErr == nil {
			firstErr = err
		}
	}
	return nil, firstErr
}

func (b *builder) logBuildPhase(phase string, started time.Time, err error) {
	if !started.IsZero() {
		b.e.log.Debug("stream release validation", "release_ref", logredact.Fingerprint(b.fo.cacheID),
			"phase", phase, "duration", time.Since(started), "outcome", logredact.ErrorKind(err))
	}
}

// archiveAlternates finds independently planned postings of the same
// named archive, in preference order.
func archiveAlternates(cands []candidate, primary candidate) []candidate {
	if primary.set == nil {
		return nil
	}
	var alternatives []candidate
	for _, c := range cands {
		if c.archiveFallback() && c.kind == primary.kind && c.set.Family == primary.set.Family && c.set.Name == primary.set.Name {
			alternatives = append(alternatives, c)
		}
	}
	return alternatives
}

// candidates lists playable-looking files and archive sets, largest first.
func (b *builder) candidates(files []*postedFile) []candidate {
	if hint, ok := b.rel.doc.NonVideoHint(); ok {
		return b.nonVideoCandidates(files, hint)
	}
	b.rel.infoMu.RLock()
	defer b.rel.infoMu.RUnlock()
	var out, possible []candidate
	add := func(c candidate, info nzb.FileInfo) {
		switch {
		case info.Sample || info.Extra:
		case info.PossibleExtra:
			possible = append(possible, c)
		default:
			out = append(out, c)
		}
	}
	for _, pf := range files {
		if b.rel.targetFiles != nil && !b.rel.targetFiles[pf] {
			continue
		}
		f := pf.file
		if f.Info.Kind == nzb.KindVideo || f.Info.Kind == nzb.KindISO {
			add(candidate{kind: f.Info.Kind, files: []*postedFile{pf}, bytes: f.Bytes()}, f.Info)
		}
	}
	archives := b.rel.playbackArchivePlanLocked()
	for _, s := range archives.sets {
		if s.Kind == nzb.KindSplit && len(s.Volumes) > 0 {
			switch nzb.Classify("x." + s.Volumes[0].Info.Ext).Kind {
			case nzb.KindVideo, nzb.KindISO, nzb.KindUnknown, nzb.KindSplit, nzb.KindRAR:
			default:
				continue // e.g. a split .iso; "name.2024.001" stays (sniffed)
			}
		}
		if len(s.Volumes) > 0 {
			add(candidate{kind: s.Kind, set: s.Set, bytes: s.Bytes(), files: s.files}, s.Volumes[0].Info)
		}
	}
	if len(out) == 0 && len(possible) == 1 {
		out = possible
	}
	for i := range out {
		out[i].stereo = releaseparse.IsStereo(releaseparse.StereoName(out[i].files[0].Name()))
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].bytes > out[j].bytes })
	if movie, ok := b.rel.doc.MovieHint(); ok && len(movie.WantedLanguages) > 0 && len(out) > 1 {
		mc := make([]releaseparse.MovieCandidate, len(out))
		for i, c := range out {
			name := ""
			switch {
			case c.set != nil:
				name = c.set.Name + ".mkv"
			case len(c.files) > 0:
				name = c.files[0].Name()
			}
			mc[i] = releaseparse.MovieCandidate{Path: name, Size: c.bytes}
		}
		order := releaseparse.OrderMovieCandidates(mc, movie.Titles, movie.OriginalLanguage, movie.WantedLanguages)
		reordered := make([]candidate, len(out))
		for i, idx := range order {
			reordered[i] = out[idx]
		}
		out = reordered
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].archiveFallback() != out[j].archiveFallback() {
			return !out[i].archiveFallback()
		}
		return !out[i].stereo && out[j].stereo
	})
	return out
}

// nonVideoCandidates lists candidate loose files and archive sets for an NZB
// carrying nzb.MetaNonVideo, skipping video-only sample/extra filtering.
func (b *builder) nonVideoCandidates(files []*postedFile, hint nzb.NonVideoHint) []candidate {
	b.rel.infoMu.RLock()
	defer b.rel.infoMu.RUnlock()

	if hint.ExplicitFile && hint.RawFile {
		var selectable []*postedFile
		for _, pf := range files {
			if !pf.file.RepairOnly && (b.rel.targetFiles == nil || b.rel.targetFiles[pf]) {
				selectable = append(selectable, pf)
			}
		}
		if hint.ExactFile != "" {
			names := make([]string, len(selectable))
			for i, pf := range selectable {
				names[i] = pf.file.Name
			}
			if idx, ok, _ := nzb.MatchPathIndex(names, hint.ExactFile); ok {
				pf := selectable[idx]
				return []candidate{{kind: pf.file.Info.Kind, files: []*postedFile{pf}, bytes: pf.file.Bytes(), rawNonVideo: true, matchRank: 3}}
			}
			origNames := make([]string, len(selectable))
			for i, pf := range selectable {
				origNames[i] = pf.file.OriginalName()
			}
			if idx, ok, _ := nzb.MatchPathIndex(origNames, hint.ExactFile); ok {
				pf := selectable[idx]
				return []candidate{{kind: pf.file.Info.Kind, files: []*postedFile{pf}, bytes: pf.file.Bytes(), rawNonVideo: true, matchRank: 3}}
			}
		}
		for _, pf := range selectable {
			if pf.file.Info.Kind == nzb.KindPar2 {
				continue
			}
			return []candidate{{kind: pf.file.Info.Kind, files: []*postedFile{pf}, bytes: pf.file.Bytes(), rawNonVideo: true, matchRank: 3}}
		}
		return nil
	}

	var out []candidate
	var loose []*postedFile
	for _, pf := range files {
		f := pf.file
		if f.Info.Kind == nzb.KindPar2 {
			continue
		}
		if f.Info.Kind.IsArchive() {
			continue
		}
		if !hint.ExplicitFile {
			loose = append(loose, pf)
		}
	}

	if !hint.ExplicitFile {
		if hint.Member != "" {
			names := make([]string, len(loose))
			for i, pf := range loose {
				names[i] = pf.file.Name
			}
			if idx, ok, _ := nzb.MatchPathIndex(names, hint.Member); ok {
				pf := loose[idx]
				out = append(out, candidate{kind: pf.file.Info.Kind, files: []*postedFile{pf}, bytes: pf.file.Bytes(), rawNonVideo: true, matchRank: 3})
			}
		} else if hint.Track.NonEmpty() {
			names := make([]string, len(loose))
			for i, pf := range loose {
				names[i] = pf.file.Name
			}
			if idx, ok, _ := nzb.MatchTrackIndex(names, *hint.Track, hint.MIME); ok {
				pf := loose[idx]
				out = append(out, candidate{kind: pf.file.Info.Kind, files: []*postedFile{pf}, bytes: pf.file.Bytes(), rawNonVideo: true, matchRank: 3})
			}
		} else if hint.MemberIndex == nil && nzb.IsNonVideoMIME(hint.MIME) {
			for _, pf := range loose {
				if rank := nzb.NonVideoMatchRank(pf.file.Name, hint.MIME); rank > 0 {
					out = append(out, candidate{kind: pf.file.Info.Kind, files: []*postedFile{pf}, bytes: pf.file.Bytes(), rawNonVideo: true, matchRank: rank})
				}
			}
		}
	}

	for _, s := range b.rel.playbackArchivePlanLocked().sets {
		if s.Kind == nzb.KindSplit && len(s.Volumes) > 0 {
			inner := "x." + s.Volumes[0].Info.Ext
			k := nzb.Classify(inner).Kind
			if k != nzb.KindUnknown && k != nzb.KindSplit && k != nzb.KindRAR && k != nzb.KindSevenZip && k != nzb.KindZIP &&
				nzb.NonVideoMatchRank(inner, hint.MIME) == 0 && hint.Member == "" && !hint.ExplicitFile {
				continue
			}
		}
		c := candidate{kind: s.Kind, set: s.Set, bytes: s.Bytes(), files: s.files}
		if hint.Track.NonEmpty() && hint.Track.Disc > 0 {
			setDisc := nzb.ParseDirDisc(s.Name)
			if setDisc == 0 && len(s.Volumes) > 0 {
				setDisc = nzb.ParseDirDisc(s.Volumes[0].Name)
			}
			switch {
			case setDisc == hint.Track.Disc:
				c.matchRank = 2
			case setDisc == 0:
				c.matchRank = 1
			default:
				c.matchRank = 0
			}
		}
		out = append(out, c)
	}

	sort.SliceStable(out, func(i, j int) bool {
		if out[i].archiveFallback() != out[j].archiveFallback() {
			return !out[i].archiveFallback()
		}
		if out[i].matchRank != out[j].matchRank {
			return out[i].matchRank > out[j].matchRank
		}
		return out[i].bytes > out[j].bytes
	})
	return out
}

// A loose video far below the largest video is unlikely to be the feature.
const minLooseVideoRatio = 0.15

func (c candidate) archiveFallback() bool { return c.set != nil && c.set.Fallback }

func (b *builder) playbackCandidates(cands []candidate) []candidate {
	// Archive size measures the whole set, which may contain no video.
	maxBytes := largestLooseVideoBytes(cands)
	var out []candidate
	for _, c := range cands {
		if c.kind == nzb.KindVideo && float64(c.bytes) < minLooseVideoRatio*float64(maxBytes) &&
			b.flatBluRayStreams[c.files[0]] == "" && !b.isPostedDiscStream(c.files[0]) {
			continue
		}
		if b.runtimeExcluded(c.files) {
			continue
		}
		out = append(out, c)
	}
	return out
}

func largestLooseVideoBytes(cands []candidate) int64 {
	var largest int64
	for _, c := range cands {
		if c.kind == nzb.KindVideo || c.kind == nzb.KindISO {
			largest = max(largest, c.bytes)
		}
	}
	return largest
}

func largestCandidateBytes(cands []candidate) int64 {
	var largest int64
	for _, c := range cands {
		largest = max(largest, c.bytes)
	}
	return largest
}

func (b *builder) undersizedRestoredVideo(p *plan) bool {
	if p.kind != kindPlain || len(p.vols) != 1 || b.isPostedDiscStream(p.vols[0]) {
		return false
	}
	cands := b.candidates(b.rel.files)
	return float64(p.vols[0].file.Bytes()) < minLooseVideoRatio*float64(largestCandidateBytes(cands)) || b.shouldProbe(cands)
}

func hasMultipleMovieCandidates(cands []candidate) bool {
	maxBytes, maxVideo := largestCandidateBytes(cands), largestLooseVideoBytes(cands)
	features, loose := 0, 0
	for _, c := range cands {
		size := float64(c.bytes)
		if size >= 0.35*float64(maxBytes) {
			features++
		}
		if (c.kind == nzb.KindVideo || c.kind == nzb.KindISO) && size >= minLooseVideoRatio*float64(maxVideo) {
			loose++
		}
	}
	return features > 1 || loose > 1
}

// listedRARGap can reject before opening PAR2 or sampling any articles.
// Each opaque NZB file can supply at most one missing numbered volume.
// Leave candidate identification in charge when the opaque files could
// supply the main feature or close a gap in any candidate.
func (b *builder) listedRARGap(cands []candidate) error {
	for _, c := range cands {
		if c.kind != nzb.KindRAR || c.set == nil || len(c.set.Missing) == 0 ||
			c.set.Name == "\x00obfuscated-rar" || b.runtimeExcluded(c.files) {
			return nil
		}
	}
	if len(cands) == 0 || b.shouldProbe(cands) {
		return nil
	}
	b.rel.infoMu.RLock()
	unknown := 0
	for _, pf := range b.rel.files {
		if pf.file.Info.Kind == nzb.KindUnknown && (b.rel.targetFiles == nil || b.rel.targetFiles[pf]) {
			unknown++
		}
	}
	b.rel.infoMu.RUnlock()
	for _, c := range cands {
		if len(c.set.Missing) <= unknown {
			return nil
		}
	}
	return b.archiveGap(cands[0])
}

func (b *builder) archiveGap(c candidate) error {
	if c.set != nil && len(c.set.Missing) > 0 {
		if c.kind == nzb.KindRAR {
			if b.missingOpaqueHeadSet != "" && c.set.Name == b.missingOpaqueHeadSet {
				return fmt.Errorf("%w: %s set %q lacks volumes %v; an opaque posted file head was also missing on all providers: %w: %w", ErrIncomplete, c.kind, c.set.Name, c.set.Missing, core.ErrArticleMissing, core.ErrReleaseRejected)
			}
			return fmt.Errorf("%w: %s set %q lacks volumes %v: %w", ErrIncomplete, c.kind, c.set.Name, c.set.Missing, core.ErrReleaseRejected)
		}
		return incompleteError("%s set %q lacks volumes %v", c.kind, c.set.Name, c.set.Missing)
	}
	return nil
}

func (b *builder) planFor(ctx context.Context, c candidate) (*plan, error) {
	if err := b.archiveGap(c); err != nil {
		return nil, err
	}
	if len(c.files) == 0 {
		return nil, ErrNoPlayableFile
	}
	for _, pf := range c.files {
		if m := pf.file.Missing(); len(m) > 0 {
			return nil, incompleteError("%s lacks %d of %d parts (first: %d)", pf.Name(), len(m), pf.file.SegmentCount(), m[0])
		}
	}
	if b.candidateReady != nil {
		b.candidateReady(c.files)
	}
	if c.rawNonVideo {
		return b.planPlainRaw(ctx, c.files[0])
	}
	switch c.kind {
	case nzb.KindVideo, nzb.KindISO:
		if movie, ok := b.rel.doc.MovieHint(); ok && len(movie.Titles) > 0 && hasMultipleMovieCandidates(b.candidates(b.rel.files)) && !releaseparse.MovieFileMatches(c.files[0].Name(), movie.Titles, movie.Year) && b.flatBluRayStreams[c.files[0]] == "" && !b.isPostedDiscStream(c.files[0]) {
			return nil, ErrNoPlayableFile
		}
		if h, ok := b.rel.doc.EpisodeHint(); ok && !memberMatchesHint(h, c.files[0].Name()) && len(b.candidates(b.rel.files)) > 1 {
			return nil, ErrNoPlayableFile
		}
		return b.planPlain(ctx, c.files[0])
	case nzb.KindRAR:
		return b.planRAR(ctx, c.files)
	case nzb.KindSevenZip:
		return b.plan7z(ctx, c.files)
	case nzb.KindZIP:
		return b.planZIP(ctx, c.files)
	case nzb.KindSplit:
		return b.planSplit(ctx, c.files)
	}
	return nil, ErrNoPlayableFile
}

func (r *release) fileInfo(pf *postedFile) (string, nzb.FileInfo, bool) {
	r.infoMu.RLock()
	defer r.infoMu.RUnlock()
	return pf.Name(), pf.file.Info, pf.file.Obfuscated
}

func (r *release) identifyFile(pf *postedFile, name string, info nzb.FileInfo, obfuscated bool) {
	r.setFileInfo(func() {
		pf.file.Name, pf.file.Info, pf.file.Obfuscated = name, info, obfuscated
		pf.setName(name)
	})
}

// setFileInfo applies a change to nzb file identification under infoMu.
func (r *release) setFileInfo(fn func()) {
	r.infoMu.Lock()
	fn()
	r.archives.Store(nil)
	r.infoMu.Unlock()
}

// head fetches slot 0 of each file in parallel (learning their sizes).
func (b *builder) heads(ctx context.Context, files []*postedFile) error {
	return b.parallel(ctx, len(files), func(ctx context.Context, i int) error {
		_, err := b.e.segment(ctx, b.rel, files[i], 0, b.prio, b.fo)
		return err
	})
}

// parallel runs fn(0..n-1) with bounded concurrency, returning the first
// error and cancelling the rest.
func (b *builder) parallel(ctx context.Context, n int, fn func(ctx context.Context, i int) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	sem := make(chan struct{}, b.e.opts.OpenParallel)
	var wg sync.WaitGroup
	var once sync.Once
	var first error
	for i := 0; i < n; i++ {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
		}
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()
			if ctx.Err() != nil {
				return
			}
			if err := fn(ctx, i); err != nil {
				once.Do(func() { first = err; cancel() })
			}
		}(i)
	}
	wg.Wait()
	if first != nil {
		return first
	}
	return ctx.Err()
}

// fileReader is an io.ReaderAt over one posted file, used to parse archive
// headers.
type fileReader struct {
	ctx  context.Context
	b    *builder
	pf   *postedFile
	prio core.Priority
}

func (b *builder) reader(ctx context.Context, pf *postedFile) *fileReader {
	return &fileReader{ctx: ctx, b: b, pf: pf, prio: b.prio}
}

func (r *fileReader) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, fmt.Errorf("stream: negative offset")
	}
	want := p
	if r.pf.SizeKnown() {
		size := r.pf.Size()
		if off >= size {
			return 0, io.EOF
		}
		if rem := size - off; int64(len(want)) > rem {
			want = want[:rem]
		}
	}
	n, err := r.b.e.readFile(r.ctx, r.b.rel, r.pf, want, off, r.prio, r.b.fo)
	core.NoteSourceBytesRead(r.ctx, n)
	if err == nil && n < len(p) {
		err = io.EOF
	}
	return n, err
}

// sniff fetches (if needed) and returns the first bytes of a posted file.
func (b *builder) sniff(ctx context.Context, pf *postedFile) ([]byte, error) {
	seg, err := b.e.segment(ctx, b.rel, pf, 0, b.prio, b.fo)
	if err != nil {
		return nil, err
	}
	if seg.begin != 0 {
		return nil, nil
	}
	return seg.data, nil
}
