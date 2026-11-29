package catalog

import (
	"encoding/json"
	"testing"

	"github.com/braedonsaunders/ether/internal/config"
	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/store"
)

// Plugin titles (music artists, albums) carry no catalogue facts such as
// country, so a server-wide country hide rule must not fail closed on them
// for a library-restricted viewer, while catalogue titles with unknown
// facts stay hidden.
func TestPluginTitlesNeverUndecidedForRestrictedViewer(t *testing.T) {
	db := store.OpenTest(t)
	rule := []core.LibraryExclusion{{Name: "Exclusion 1", MediaType: "mixed", Match: "all", Rules: []core.CollectionRule{{Field: "country", Op: "in", Value: json.RawMessage(`["PK","IN","AE","SA","LB"]`)}}}}
	c, err := New(db, nil, config.Catalog{}, nil, WithLibraryPolicies(testPolicies(rule, "")))
	if err != nil {
		t.Fatal(err)
	}
	owner := &core.User{ID: 1, IsOwner: true}
	friend := &core.User{ID: 2, AllowedLibraries: []core.LibraryID{6, 5, 1, 10, 11, 2, 7}}
	artist := core.Title{Key: core.PluginKey(117617), Type: core.TypeShow, KindLevel: "artist", Title: "System of a Down", Rating: 8.9, LibraryID: 7}
	album := core.Title{Key: core.PluginKey(117618), Type: core.TypeSeason, KindLevel: "album", Title: "Toxicity", LibraryID: 7}
	show := core.Title{Key: core.ShowKey(4242), Type: core.TypeShow, Title: "Catalogue Show"}
	for _, tc := range []struct {
		name string
		u    *core.User
		t    *core.Title
		want bool
	}{
		{"owner artist", owner, &artist, true},
		{"friend artist", friend, &artist, true},
		{"friend album", friend, &album, true},
		{"owner show", owner, &show, true},
		{"friend catalogue show without facts", friend, &show, false},
	} {
		if got := c.VisibleForViewer(tc.u, tc.t); got != tc.want {
			t.Errorf("%s: VisibleForViewer = %v, want %v", tc.name, got, tc.want)
		}
	}
	for _, u := range []*core.User{owner, friend} {
		if !c.DiscoveryVisibleForViewer(u, &artist) {
			t.Errorf("user %d: artist hidden from discovery", u.ID)
		}
	}
}
