package core

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
)

// The shared lossy-then-flac contract fixture decodes with `provisional` per
// source, and a false value never appears on the wire.
func TestPlayableSourceProvisionalContractFixture(t *testing.T) {
	raw, err := os.ReadFile("../../../../orchestration/artifacts/lossy-then-flac/contract-fixture.json")
	if err != nil {
		t.Skipf("contract fixture not available: %v", err)
	}
	var fx struct {
		FlacLed  KindResolveResponse `json:"flacLedWithProvisionalLossy"`
		LossyOnl KindResolveResponse `json:"lossyOnly"`
	}
	if err := json.Unmarshal(raw, &fx); err != nil {
		t.Fatal(err)
	}
	if len(fx.FlacLed.Sources) != 2 || fx.FlacLed.Sources[0].Provisional || !fx.FlacLed.Sources[1].Provisional {
		t.Fatalf("flac-led answer: %+v", fx.FlacLed.Sources)
	}
	if len(fx.LossyOnl.Sources) != 2 || !fx.LossyOnl.Sources[0].Provisional || !fx.LossyOnl.Sources[1].Provisional {
		t.Fatalf("lossy-only answer: %+v", fx.LossyOnl.Sources)
	}
	out, err := json.Marshal(fx.FlacLed.Sources[0])
	if err != nil || strings.Contains(string(out), "provisional") {
		t.Fatalf("false provisional on the wire: %s (%v)", out, err)
	}
	out, _ = json.Marshal(fx.FlacLed.Sources[1])
	if !strings.Contains(string(out), `"provisional":true`) {
		t.Fatalf("provisional missing on the wire: %s", out)
	}
}
