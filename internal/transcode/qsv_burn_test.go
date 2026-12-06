package transcode

import (
	"strings"
	"testing"

	"github.com/braedonsaunders/ether/internal/core"
)

func qsvBurnSpec(t *testing.T, bitDepth int, burn bool) runSpec {
	t.Helper()
	info := mustParse(t, "mkv_pgs.json")
	v := info.Video()
	v.Codec, v.BitDepth = "hevc", bitDepth
	v.PixelFormat = "yuv420p"
	if bitDepth > 8 {
		v.PixelFormat = "yuv420p10le"
	}
	d := core.Decision{Kind: core.DecisionTranscode, Container: ContainerMatroska, VideoCodec: "h264", MaxHeight: 1080, BitrateKbps: 4000, AudioStream: 1, AudioCopy: true, SubtitleStream: 5, BurnSubtitles: burn}
	s := baseSpec(info, d)
	s.Accel = core.HWAccel{Name: AccelQSV, Device: "/dev/dri/renderD128", Encoders: []string{"h264_qsv", "hevc_qsv"}}
	s.Features.hwaccels = map[string]bool{"qsv": true}
	s.Features.filters["vpp_qsv"] = true
	return s
}

// QSV frames cannot feed the software subtitles filter for a 10-bit source
// (ffmpeg: "Impossible to convert between the formats ... src: qsv"), so the
// first run decodes in software instead of failing after the source opens.
func TestQSVBurnTenBitSkipsHardwareDecode(t *testing.T) {
	args := buildArgs(qsvBurnSpec(t, 10, true))
	if !strings.Contains(argValue(args, "-filter_complex"), "subtitles=filename=") {
		t.Fatalf("expected a subtitles burn graph: %s", joined(args))
	}
	mustNotContain(t, args, "-hwaccel")
	mustContain(t, args, "-c:v h264_qsv")
}

func TestQSVBurnEightBitKeepsHardwareDecode(t *testing.T) {
	mustContain(t, buildArgs(qsvBurnSpec(t, 8, true)), "-hwaccel qsv", "subtitles=filename=", "-c:v h264_qsv")
}

func TestQSVTenBitWithoutBurnKeepsHardwareDecode(t *testing.T) {
	mustContain(t, buildArgs(qsvBurnSpec(t, 10, false)), "-hwaccel qsv", "-c:v h264_qsv")
}
