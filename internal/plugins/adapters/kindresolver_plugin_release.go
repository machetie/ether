package adapters

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/kindstream"
	"github.com/braedonsaunders/ether/internal/plugins"
)

// Plugin releases (#792): an indexer_search candidate a source plugin
// answered for a category it declared. It has no info hash or NZB, so
// release_files asks the plugin (GET /ether/files/{id}) and a release
// source opens through the plugin's open route (GET /ether/open/{id} with
// the chosen file). The bytes then stream like any plugin range source:
// HTTP Range reads whose every host, redirects included, must be in the
// source plugin's permissions.network.

const (
	maxPluginReleaseFiles   = 2000
	pluginReleaseFilesRoute = "/ether/files/"
)

// pluginReleaseOf is the plugin release a hint names, or nil.
func pluginReleaseOf(hint *core.ReleaseHint) *core.PluginReleaseRef {
	if hint == nil || hint.Candidate == nil || hint.Candidate.PluginRelease == nil {
		return nil
	}
	ref := hint.Candidate.PluginRelease
	if strings.TrimSpace(ref.Plugin) == "" || strings.TrimSpace(ref.ID) == "" {
		return nil
	}
	return ref
}

// pluginReleaseSource checks that a handed-back reference names an enabled
// source plugin that declared category searches; a caller cannot point
// Ether at any other plugin's routes.
func (r *KindResolver) pluginReleaseSource(ctx context.Context, ref core.PluginReleaseRef) (plugins.Record, error) {
	if r.mgr == nil {
		return plugins.Record{}, core.ErrSourceUnavailable
	}
	if len(ref.ID) > maxPluginReleaseIDBytes {
		return plugins.Record{}, fmt.Errorf("plugin release id too long: %w", core.ErrReleaseRejected)
	}
	rec, err := r.mgr.Get(ctx, ref.Plugin)
	if err != nil || !rec.Enabled || rec.Manifest.SourceSearch() == nil {
		return plugins.Record{}, fmt.Errorf("plugin release from %s: %w", ref.Plugin, core.ErrSourceUnavailable)
	}
	return rec, nil
}

// pluginReleaseStatusError maps a non-2xx answer of a source plugin's open or
// files route. 404 and 410 mean the plugin no longer has the release: the
// error also matches kindstream.ErrPluginAnswer so the release is refused and
// the kind plugin is asked for another. Every other status is transient.
func pluginReleaseStatusError(route, plugin, id string, status int) error {
	if status == http.StatusNotFound || status == http.StatusGone {
		return fmt.Errorf("plugin %s %s %s status %d: %w: %w", plugin, route, id, status, core.ErrSourceUnavailable, kindstream.ErrPluginAnswer)
	}
	return fmt.Errorf("plugin %s %s %s status %d: %w", plugin, route, id, status, core.ErrSourceUnavailable)
}

// fileSources is the StreamSources that checks and opens owner-folder
// files for this resolver: the bound one when there is one, so grabs and
// failures are counted on the same usage as title playback.
func (r *KindResolver) fileSources() *StreamSources {
	if r.sources != nil {
		return r.sources
	}
	if ss, _ := r.indexer.(*StreamSources); ss != nil {
		return ss
	}
	ss := NewStreamSources(nil)
	ss.Bind(r.mgr, nil)
	return ss
}

// pluginFileReleaseMissing is a handed-back owner-folder file that no
// longer passes its grant checks (revoked, unmounted, moved): unavailable
// now, with nothing remembered against it, as a files route's 404 is. The
// error names only the file's base name, never its path.
func pluginFileReleaseMissing(plugin, file string, err error) error {
	if file == "" {
		return fmt.Errorf("plugin %s folder file unavailable: %v: %w: %w", plugin, err, core.ErrSourceUnavailable, kindstream.ErrPluginAnswer)
	}
	return fmt.Errorf("plugin %s file %s: %v: %w: %w", plugin, pluginFileBase(file), err, core.ErrSourceUnavailable, kindstream.ErrPluginAnswer)
}

// folderFilePath maps an opaque owner-folder reference back to its file,
// server-side only. ok is false for an ordinary lazy reference.
func pluginFileBase(file string) string {
	return filepath.Base(strings.ReplaceAll(file, "\\", "/"))
}

func (r *KindResolver) folderFilePath(ctx context.Context, ref core.PluginReleaseRef) (file string, ok bool, err error) {
	raw, isFolder := strings.CutPrefix(strings.TrimSpace(ref.ID), core.PluginFileRefPrefix)
	if !isFolder {
		return "", false, nil
	}
	if r.pluginNZBs == nil {
		return "", true, pluginFileReleaseMissing(ref.Plugin, "", core.ErrSourceUnavailable)
	}
	file, err = r.pluginNZBs.ResolvePluginFolderFile(ctx, ref.Plugin, raw)
	if err != nil {
		return "", true, pluginFileReleaseMissing(ref.Plugin, "", err)
	}
	return file, true, nil
}

// pluginReleaseFiles answers release_files for a plugin candidate.
func (r *KindResolver) pluginReleaseFiles(ctx context.Context, cand core.SourceCandidate) ([]core.SourceCandidate, error) {
	ref := *cand.PluginRelease
	rec, err := r.pluginReleaseSource(ctx, ref)
	if err != nil {
		return nil, err
	}
	if file, isFolder, ferr := r.folderFilePath(ctx, ref); isFolder {
		if ferr != nil {
			return nil, ferr
		}
		local := r.fileSources()
		var resolved string
		var size int64
		if rec.Manifest.RuntimeKind() == "remote" {
			f, verr := local.validateRemoteFile(ctx, rec.ID, file)
			if verr != nil {
				return nil, pluginFileReleaseMissing(rec.ID, file, verr)
			}
			resolved = f.full
			size, verr = local.remoteFileSize(ctx, rec.ID, resolved)
			if verr != nil {
				return nil, pluginFileReleaseMissing(rec.ID, file, verr)
			}
		} else {
			checked, info, verr := local.validateLocalFile(ctx, rec.ID, file)
			if verr != nil {
				return nil, pluginFileReleaseMissing(rec.ID, file, verr)
			}
			resolved, size = checked, info.Size()
		}
		out := cand
		out.Files = []core.ReleaseFile{{Index: 0, Path: pluginFileBase(resolved), Size: size}}
		out.FileCount = 1
		return []core.SourceCandidate{out}, nil
	}
	workKey := "release_files:plugin:" + rec.ID + ":" + ref.ID
	if handed, ok := r.takeSourceHandoff(workKey); ok {
		noteResolveSourceWork(ctx, workKey, true)
		return handed, nil
	}
	endWork := beginResolveSourceWork(ctx, workKey)
	defer endWork()
	raw, _, err := r.runDetachedSourceFlight(ctx, workKey, sourceReleaseFilesTimeout, func(workCtx context.Context) (any, error) {
		resp, err := r.mgr.Call(workCtx, rec.ID, plugins.Request{Method: http.MethodGet, Path: pluginReleaseFilesRoute + url.PathEscape(ref.ID)})
		if err != nil {
			return nil, fmt.Errorf("plugin %s files %s: %w", rec.ID, ref.ID, core.ErrSourceUnavailable)
		}
		if resp.Status < 200 || resp.Status > 299 {
			return nil, pluginReleaseStatusError("files", rec.ID, ref.ID, resp.Status)
		}
		var answer struct {
			Files []struct {
				Path string `json:"path"`
				Size int64  `json:"size"`
			} `json:"files"`
		}
		if err := json.Unmarshal(resp.Body, &answer); err != nil {
			return nil, fmt.Errorf("plugin %s files %s invalid json: %w", rec.ID, ref.ID, core.ErrSourceUnavailable)
		}
		out := cand
		out.Files = make([]core.ReleaseFile, 0, min(len(answer.Files), maxPluginReleaseFiles))
		for _, f := range answer.Files {
			if len(out.Files) == maxPluginReleaseFiles {
				break
			}
			p := strings.TrimSpace(f.Path)
			if p == "" {
				continue
			}
			out.Files = append(out.Files, core.ReleaseFile{Index: len(out.Files), Path: p, Size: max(f.Size, 0)})
		}
		out.FileCount = len(out.Files)
		return []core.SourceCandidate{out}, nil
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
}

// openPluginRelease opens a plugin release's chosen file through the
// source plugin's open route.
func (r *KindResolver) openPluginRelease(ctx context.Context, ref core.PluginReleaseRef, rel core.Release, mime string) (core.MediaSource, error) {
	rec, err := r.pluginReleaseSource(ctx, ref)
	if err != nil {
		return nil, err
	}
	ss := r.sources
	if ss == nil {
		ss, _ = r.indexer.(*StreamSources)
	}
	if ss != nil {
		if err := ss.spendGrab(ctx, rec.ID); err != nil {
			return nil, err
		}
	}
	if file, isFolder, ferr := r.folderFilePath(ctx, ref); isFolder {
		if ferr != nil {
			return nil, ferr
		}
		// An owner-folder file is opened directly, through the same
		// grant-checked local-file payload a title file stream uses; the
		// plugin is not asked again.
		if t := rel.Target; t != nil {
			if t.FileIndex != nil && *t.FileIndex != 0 {
				return nil, fmt.Errorf("plugin %s file release has one file, index %d: %w: %w", rec.ID, *t.FileIndex, core.ErrReleaseRejected, kindstream.ErrPluginAnswer)
			}
			if exact := strings.TrimSpace(t.ExactFile); exact != "" && exact != file && exact != pluginFileBase(file) {
				return nil, fmt.Errorf("plugin %s file release has no file %q: %w: %w", rec.ID, exact, core.ErrReleaseRejected, kindstream.ErrPluginAnswer)
			}
		}
		local := r.fileSources()
		payload, err := local.prepareLocalFile(ctx, rel, rec.ID, rec.Name, file)
		if err != nil {
			return nil, pluginFileReleaseMissing(rec.ID, file, err)
		}
		return local.WrapEngine(nil).Open(ctx, rel.ID, payload)
	}
	q := map[string]string{}
	if t := rel.Target; t != nil {
		if t.ExactFile != "" {
			q["file"] = t.ExactFile
		}
		if t.FileIndex != nil {
			q["fileIndex"] = strconv.Itoa(*t.FileIndex)
		}
	}
	openCtx, cancel := context.WithTimeout(ctx, openDeadline)
	resp, err := r.mgr.Call(openCtx, rec.ID, plugins.Request{Method: http.MethodGet, Path: "/ether/open/" + url.PathEscape(ref.ID), Query: q})
	cancel()
	if err != nil {
		return nil, fmt.Errorf("plugin %s open %s: %w", rec.ID, ref.ID, core.ErrSourceUnavailable)
	}
	if resp.Status < 200 || resp.Status > 299 {
		return nil, pluginReleaseStatusError("open", rec.ID, ref.ID, resp.Status)
	}
	var opened openResponse
	if err := json.Unmarshal(resp.Body, &opened); err != nil {
		return nil, fmt.Errorf("plugin %s open %s invalid json: %w", rec.ID, ref.ID, core.ErrSourceUnavailable)
	}
	if f := strings.TrimSpace(opened.File); f != "" {
		local := r.fileSources()
		payload, err := local.prepareLocalFile(ctx, rel, rec.ID, rec.Name, f)
		if err != nil {
			return nil, err
		}
		return local.WrapEngine(nil).Open(ctx, rel.ID, payload)
	}
	if strings.TrimSpace(opened.URL) == "" {
		return nil, fmt.Errorf("plugin %s open %s returned no url or file: %w", rec.ID, ref.ID, core.ErrSourceUnavailable)
	}
	// The byte source outlives the open call, so the allowlist check runs
	// on an uncancelled context.
	allowCtx := context.WithoutCancel(ctx)
	host := r.mgr.HostFor(rec.ID)
	bs, err := kindstream.Open(ctx, core.PlayableSource{
		Pattern: kindstream.PatternRange,
		URL:     strings.TrimSpace(opened.URL),
		Headers: opened.Headers,
		MIME:    mime,
	}, kindstream.Deps{
		HTTP:    r.http,
		Backoff: r.backoff,
		Secret: func(sctx context.Context, name string) (string, error) {
			return host.SecretGet(sctx, name)
		},
		AllowHost: func(h string) bool {
			hctx, cancel := context.WithTimeout(allowCtx, 5*time.Second)
			defer cancel()
			return r.mgr.AllowNetworkHost(hctx, rec.ID, h)
		},
	})
	if err != nil {
		// The plugin's own stream URL answers 404 or 410: the plugin no
		// longer has the release, as its open route answering so would say.
		var probe *kindstream.ProbeStatusError
		if errors.As(err, &probe) && (probe.Status == http.StatusNotFound || probe.Status == http.StatusGone) {
			return nil, fmt.Errorf("plugin %s stream %s: %w: %w", rec.ID, ref.ID, err, kindstream.ErrPluginAnswer)
		}
		return nil, err
	}
	return kindstream.MediaSource(bs, rel.ID), nil
}
