package kindstream

import (
	"context"
	"fmt"
	"testing"

	"github.com/braedonsaunders/ether/internal/archive"
	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/stream"
)

func TestIsPluginRefusal(t *testing.T) {
	for name, tc := range map[string]struct {
		err  error
		want bool
	}{
		"plugin answer":      {fmt.Errorf("x: %w", ErrPluginAnswer), true},
		"incomplete":         {fmt.Errorf("%w: %w", core.ErrReleaseRejected, stream.ErrIncomplete), true},
		"missing volume":     {fmt.Errorf("part01.rar: %w", archive.ErrMissingVolume), true},
		"unstreamable":       {core.ErrArchiveUnstreamable, true},
		"no usable file":     {core.ErrNoUsableFile, true},
		"timeout":            {fmt.Errorf("open: %w", context.DeadlineExceeded), false},
		"timeout and reject": {fmt.Errorf("%w: %w", stream.ErrIncomplete, context.DeadlineExceeded), false},
		"canceled":           {context.Canceled, false},
		"article missing":    {core.ErrArticleMissing, false},
		"source unavailable": {core.ErrSourceUnavailable, false},
		"nil":                {nil, false},
	} {
		if got := IsPluginRefusal(tc.err); got != tc.want {
			t.Errorf("%s: IsPluginRefusal = %v, want %v", name, got, tc.want)
		}
	}
}
