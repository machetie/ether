package plex

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/frontend"
)

// issuedPrepareRuntime answers PrepareSource per release, so a test can make
// the release a Part id was issued for refuse while the slot opens another.
type issuedPrepareRuntime struct {
	frontend.SessionRuntime
	calls    []string // "release/exact"
	exactErr error    // answer for an exact open
	exact    bool     // the playback offers ExactVariantPlayback
}

// Playback returns a playback that also implements ExactVariantPlayback when
// the test asks for it, as the real one does.
func (r *issuedPrepareRuntime) Playback() frontend.Playback {
	p := r.SessionRuntime.Playback()
	if r.exact {
		return exactPlayback{p}
	}
	return p
}

type exactPlayback struct{ frontend.Playback }

func (exactPlayback) PrepareExactVariant(context.Context, *core.User, core.RatingKey, core.ClientCaps, string) (*core.PlaySession, error) {
	return nil, core.ErrNotAvailable
}

func (r *issuedPrepareRuntime) PrepareSource(_ context.Context, _ *core.User, _ core.RatingKey, _ core.ClientCaps, release string, exact bool, _ time.Duration) (*core.PlaySession, error) {
	tag := release + "/open"
	if exact {
		tag = release + "/exact"
	}
	r.calls = append(r.calls, tag)
	if exact {
		if r.exactErr != nil {
			return nil, r.exactErr
		}
		return &core.PlaySession{ID: "session-" + release}, nil
	}
	return &core.PlaySession{ID: "session-decision"}, nil
}

func TestPrepareIssuedVersionPluginFallback(t *testing.T) {
	cases := []struct {
		name      string
		key       core.RatingKey
		download  bool
		exactErr  error
		wantID    string
		wantErr   error
		wantCalls []string
	}{
		{"issued release still opens", core.PluginKey(5), false, nil, "session-relA", nil, []string{"relA/exact"}},
		{"issued release gone, decision source served", core.PluginKey(5), false, core.ErrNotAvailable, "session-decision", nil, []string{"relA/exact", "/open"}},
		{"issued release unavailable version", core.PluginKey(5), false, core.ErrVersionUnavailable, "session-decision", nil, []string{"relA/exact", "/open"}},
		{"issued release refuses for another reason", core.PluginKey(5), false, core.ErrUnauthorized, "", core.ErrUnauthorized, []string{"relA/exact"}},
		{"plugin track on download=1 falls back", core.PluginKey(5), true, core.ErrNotAvailable, "session-decision", nil, []string{"relA/exact", "/open"}},
		{"other item types without download=1 fall back (upstream)", core.RatingKey(77), false, core.ErrNotAvailable, "session-decision", nil, []string{"relA/exact", "/open"}},
		{"other item types keep the selected release on download=1", core.RatingKey(77), true, core.ErrNotAvailable, "", core.ErrNotAvailable, []string{"relA/exact"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture()
			defer f.srv.Close()
			rt := &issuedPrepareRuntime{SessionRuntime: f.srv.sessionRuntime(), exactErr: c.exactErr, exact: true}
			st := f.srv.loadRuntimeState()
			st.runtime = rt
			f.srv.rtState.Store(&st)
			pr := &Request{User: &ownerUser, ClientID: "device"}
			ctx := context.WithValue(context.Background(), partDownloadCtxKey{}, c.download)
			ps, err := f.srv.prepareIssuedVersion(ctx, pr, c.key, core.ClientCaps{ClientID: "device"}, "relA", nil, partAllowsFallback(c.download, c.key))
			if c.wantErr != nil {
				if !errors.Is(err, c.wantErr) {
					t.Fatalf("err = %v, want %v", err, c.wantErr)
				}
			} else if err != nil || ps == nil || ps.ID != c.wantID {
				t.Fatalf("ps = %+v err = %v, want session %s", ps, err, c.wantID)
			}
			if !slices.Equal(rt.calls, c.wantCalls) {
				t.Fatalf("calls = %v, want %v", rt.calls, c.wantCalls)
			}
		})
	}
}

// handlePart passes these two gates; plugin tracks are read as download=1
// ranges, every other item keeps the exact release there.
func TestPartDownloadGates(t *testing.T) {
	for _, c := range []struct {
		download bool
		key      core.RatingKey
		want     bool
	}{
		{false, core.PluginKey(5), true}, {true, core.PluginKey(5), true},
		{false, core.RatingKey(77), true}, {true, core.RatingKey(77), false},
	} {
		if got := partAllowsFallback(c.download, c.key); got != c.want {
			t.Errorf("partAllowsFallback(%v, %v) = %v, want %v", c.download, c.key, got, c.want)
		}
		if got := partKeepsAdmittedRelease(c.download, c.key); got != c.want {
			t.Errorf("partKeepsAdmittedRelease(%v, %v) = %v, want %v", c.download, c.key, got, c.want)
		}
	}
}
