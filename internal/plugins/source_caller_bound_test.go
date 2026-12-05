package plugins

import "testing"

func TestIsSourceCallerBoundRoute(t *testing.T) {
	for path, want := range map[string]bool{
		"/ether/search":                true,
		"/ether/search?q=x":            true,
		"/ether/files/abc":             true,
		"/ether/open/abc":              true,
		"/ether/job/prewarm":           false,
		"/ether/v1/kinds/music/browse": false,
		"/ether/channels.json":         false,
	} {
		if got := isSourceCallerBoundRoute(path); got != want {
			t.Errorf("isSourceCallerBoundRoute(%q) = %v, want %v", path, got, want)
		}
	}
}
