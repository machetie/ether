package adapters

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
)

// gatedProbeEngine is a probeEngine whose listings wait for a gate, so a test
// can look at a running flight.
type gatedProbeEngine struct {
	probeEngine
	gate chan struct{}
}

func (e gatedProbeEngine) ListFilesWith(ctx context.Context, id string, data []byte, skip bool) ([]core.ReleaseFile, core.ReleaseListStats, error) {
	select {
	case <-e.gate:
	case <-ctx.Done():
		return nil, core.ReleaseListStats{}, ctx.Err()
	}
	return e.probeEngine.ListFilesWith(ctx, id, data, skip)
}

func (e gatedProbeEngine) ListFiles(ctx context.Context, id string, data []byte) ([]core.ReleaseFile, error) {
	files, _, err := e.ListFilesWith(ctx, id, data, false)
	return files, err
}

func hasSourceFlight(kr *KindResolver, key string) bool {
	kr.sourceFlightMu.Lock()
	defer kr.sourceFlightMu.Unlock()
	_, ok := kr.sourceFlights[key]
	return ok
}

// A detached listing started with skipProbe runs under the probe-less flight
// key ("release_files_skip_probe:"); a later attached call with the same flags joins it and gets the files
// with probeSkipped set; a full call afterwards runs the probe.
func TestReleaseFilesDetachWithSkipProbe(t *testing.T) {
	ctx := context.Background()
	probes := &atomic.Int32{}
	gate := make(chan struct{})
	kr := newSkipProbeResolver(t, gatedProbeEngine{probeEngine: probeEngine{probes: probes}, gate: gate})

	q := skipProbeQuery(true)
	q.Detach = true
	res, err := kr.ResolveSourcesWithResult(ctx, "p", q)
	if err != nil || !res.Started || len(res.Candidates) != 0 {
		t.Fatalf("detached skip call = %+v, %v; want started and no files", res, err)
	}
	key := "release_files:" + candidateNZBKey(*q.Candidate)
	skipKey := "release_files_skip_probe:" + candidateNZBKey(*q.Candidate)
	if !hasSourceFlight(kr, skipKey) {
		t.Fatalf("no flight under %q", skipKey)
	}
	if hasSourceFlight(kr, key) {
		t.Fatalf("detached skipProbe call used the full flight key %q", key)
	}

	type out struct {
		res core.SourceResolveResult
		err error
	}
	joined := make(chan out, 1)
	go func() {
		r, e := kr.ResolveSourcesWithResult(ctx, "p", skipProbeQuery(true))
		joined <- out{r, e}
	}()
	time.Sleep(50 * time.Millisecond) // let the call join the running flight
	close(gate)
	select {
	case o := <-joined:
		if o.err != nil || !o.res.ProbeSkipped || len(o.res.Candidates) != 1 || len(o.res.Candidates[0].Files) != 1 ||
			!o.res.Candidates[0].Files[0].SizeApproximate {
			t.Fatalf("joined call = %+v, %v; want one approximate file and probeSkipped", o.res, o.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("joined call did not return")
	}
	if probes.Load() != 0 {
		t.Fatalf("probes = %d after the probe-less listing, want 0", probes.Load())
	}

	// A full call must not read the probe-less flight or cache entry.
	full, err := kr.ResolveSourcesWithResult(ctx, "p", skipProbeQuery(false))
	if err != nil || full.ProbeSkipped || probes.Load() != 1 || full.Candidates[0].Files[0].SizeApproximate {
		t.Fatalf("full call = %+v, %v, probes=%d; want the probe to run once", full, err, probes.Load())
	}
}
