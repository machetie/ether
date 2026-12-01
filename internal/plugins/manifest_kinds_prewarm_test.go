package plugins

import (
	"strings"
	"testing"

	"github.com/braedonsaunders/ether/internal/core"
)

func TestMediaKindPrewarmValidation(t *testing.T) {
	base := func(mutate func(*MediaKindMeta)) Manifest {
		k := MediaKindMeta{
			Key:   "music",
			Label: "Music",
			Media: string(core.MediaClassMusic),
			Levels: []KindLevel{
				{Key: "album", Label: "Album", Role: string(core.MediaRoleAlbum), Container: true},
				{Key: "track", Label: "Track", Role: string(core.MediaRoleTrack), Playable: true},
			},
			Browse: KindBrowseDecl{Sorts: []string{"title"}},
			Sync:   KindSyncDecl{Mode: KindSyncPush},
		}
		if mutate != nil {
			mutate(&k)
		}
		m := contentManifest()
		m.ID = "community.example.music"
		m.Name = "Music"
		m.Ether.Capabilities = []Capability{CapCatalogProvider, CapKindResolver}
		m.Ether.Contributes.MediaKinds = []MediaKindMeta{k}
		return m
	}
	if err := base(nil).Validate(); err != nil {
		t.Fatalf("kind without prewarm failed validation: %v", err)
	}
	if err := base(func(k *MediaKindMeta) { k.Prewarm = &KindPrewarmDecl{Route: "/ether/job/resolve-album"} }).Validate(); err != nil {
		t.Fatalf("kind with prewarm failed validation: %v", err)
	}
	cases := []struct {
		name   string
		mutate func(*MediaKindMeta)
		want   string
	}{
		{"route outside jobs", func(k *MediaKindMeta) { k.Prewarm = &KindPrewarmDecl{Route: "/ether/v1/kinds/music/resolve"} }, ".prewarm.route"},
		{"route empty", func(k *MediaKindMeta) { k.Prewarm = &KindPrewarmDecl{} }, ".prewarm.route"},
		{"route with query", func(k *MediaKindMeta) { k.Prewarm = &KindPrewarmDecl{Route: "/ether/job/x?a=b"} }, ".prewarm.route"},
		{"not music", func(k *MediaKindMeta) {
			k.Media = string(core.MediaClassAudiobook)
			k.Prewarm = &KindPrewarmDecl{Route: "/ether/job/x"}
		}, ".prewarm"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := base(tc.mutate).Validate()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want substring %q", err, tc.want)
			}
		})
	}
}
