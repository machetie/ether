package plex

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/frontend"
)

// The ceiling a client declared is read from the untrimmed caps (Mobile
// bitrate is zeroed for source selection) and rides the prepare context.
func TestDeclaredQualityCap(t *testing.T) {
	f := newFixture()
	defer f.srv.Close()
	pr := &Request{User: &ownerUser, ClientID: "plezy", Product: "Plezy", Platform: "Android", Device: "Android"}
	parse := func(query string) playRequest {
		r := httptest.NewRequest("GET", "/video/:/transcode/universal/decision?path=/library/metadata/"+fightClub.Key.String()+query, nil)
		r = r.WithContext(withRequest(context.Background(), pr))
		p, err := f.srv.parsePlayRequest(r)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	p := parse("&directPlay=0&videoResolution=1280x720")
	if c := p.declaredQualityCap(); c.Height != 720 {
		t.Fatalf("videoResolution cap = %+v", c)
	}
	p = parse("&directPlay=0&maxVideoBitrate=2000")
	if c := p.declaredQualityCap(); c.BitrateKbps != 2000 {
		t.Fatalf("maxVideoBitrate cap = %+v", c)
	}
	ctx := p.sourceDecisionContext(context.Background())
	if c := core.ClientQualityCapFrom(ctx); c.BitrateKbps != 2000 {
		t.Fatalf("context cap = %+v", c)
	}
	if c := frontend.ClientQualityCap(core.ClientQualityCapFrom(ctx)); !c.Set() {
		t.Fatal("cap not set on context")
	}
	p = parse("")
	if c := p.declaredQualityCap(); c.Set() {
		t.Fatalf("no query declared %+v", c)
	}
	p.caps.DefaultRemoteBitrate, p.caps.MaxBitrateKbps = true, 4000
	if c := p.declaredQualityCap(); c.BitrateKbps != 0 {
		t.Fatalf("server default remote bitrate counted as declared: %+v", c)
	}
}
