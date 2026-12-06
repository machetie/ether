package transcode

import (
	"fmt"
	"log/slog"
	"math"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"golang.org/x/text/language"
)

// runSpec is everything needed to build one ffmpeg HLS run.
type runSpec struct {
	vaapiToneDecision *VAAPIToneDecision
	ArchiveInput      bool
	ArchiveTrim       time.Duration
	ArchiveRetuned    bool
	MeasuredArchive   bool
	waitDecode        bool // encoder startup may spend the bounded admission budget
	SoftwareDecode    bool // keep hardware encode after a decoder init failure
	HealTimestamps    bool
	CopyOrigin        bool // retain audio from the measured video presentation origin
	// CopyOriginLead is how long before its presentation the measured origin
	// keyframe is decoded (PTS minus DTS).
	CopyOriginLead time.Duration
	// RampClock keeps every run of a fast-start session on the steady clock.
	RampClock bool
	// AuthoredTimeline preserves adaptive sessions with a separate clock.
	AuthoredTimeline bool
	QSVMode          string // session-local retry override; never mutates shared capabilities
	SilenceAudio     bool
	// Only a retry of an initial run whose muxer wrote a wrapped tfdt.
	NormalizeNegativeDTS bool
	// KeepSourceRecord drops the in-band parameter set rebuild after the
	// filter failed to start on this session's source record.
	KeepSourceRecord    bool
	TextSubtitlePaths   map[int]string
	SubtitleDir         string // session directory holding normalized external subtitles
	SoftSubtitlePath    string
	SoftSubtitleIndex   int
	LoopInput           bool
	LiveKeyframeOpening bool
	LiveInput           bool
	LiveFromBacklog     bool // live HLS input: start at its first listed segment
	CopyTimestamps      bool
	// RTXTimeline preserves the native session's clock and rendition-local
	// initialization paths when ordinary FFmpeg takes over.
	RTXTimeline       bool
	InputHeaders      map[string]string
	InputScopeHeaders map[string]string
	Input             string
	Info              core.MediaInfo
	Decision          core.Decision
	// Start is the media timestamp of the run's first segment (StartSeg).
	Start time.Duration
	// SeekFrom is the input seek point of a video copy whose demuxer cannot
	// find the keyframe before Start itself (copyKeyframeBefore), when
	// HasSeekFrom.
	SeekFrom       time.Duration
	HasSeekFrom    bool
	SegDur         time.Duration
	StartSeg       int
	Dir            string
	Playlist       string // ffmpeg's own playlist file name, in Dir
	InitName       string // fMP4 init segment file name, in Dir
	VideoTimescale uint32 // retained fMP4 clock, zero for the first run
	// Accel is the hardware to use; Name AccelNone (or "") means CPU.
	Accel    core.HWAccel
	Features features
	// BigProbe raises probesize/analyzeduration (retry after a failed start).
	BigProbe bool
	// InputTimeout bounds HTTP reads for the progressive stream; a temporary
	// source stall can then reconnect without splicing another Matroska stream.
	InputTimeout time.Duration
	// Repeat encoder parameter sets on recovery so a decoder holding the
	// initial fMP4 header can decode the replacement encoder's keyframes.
	InBandHeaders bool
	// Protocol is core.ProtocolHLS or core.ProtocolDASH. For DASH, Dir is
	// the run's own directory and Playlist ffmpeg's manifest in it.
	Protocol string
	// ChunkDur is the DASH muxer's chunk length (default 1s).
	ChunkDur time.Duration
	// FastStart selects the low-latency encode (fastest presets) used for
	// the fast-start ramp segments.
	FastStart bool
	// Rate is the quality-targeted VBV rate control for this run; the zero
	// value keeps the historic bitrate-target encoding.
	Rate rateControl
	// ChunkDir, when set, makes an HLS run cut at (nearly) every keyframe
	// into this directory, numbered from 0, for the session to regroup by
	// timestamp (chunks.go). ChunkCut is the muxer's segment length then.
	ChunkDir string
	ChunkCut time.Duration
	// KeyTimes, when set, are the output timestamps a video encode forces
	// keyframes at (a chunked run's plan boundaries) instead of every
	// SegDur.
	KeyTimes               []time.Duration
	AdaptiveHLS            bool
	AdaptiveHEVCLevel      int
	AdaptiveCopyDecodeLead time.Duration
	// Target, when set, is the static-header session's video contract
	// every encode must deliver (contract.go).
	Target      *videoContract
	PictureCrop *pictureCrop
	AudioGainDB float64
	// AudioConfigName is the side file, in Dir, an fMP4 run copying ADTS
	// AAC writes its first audio frame to (adtsConfigOutput).
	AudioConfigName string
}

// segmentExt is the segment file extension for a decision's container.
func segmentExt(container string) string {
	if container == ContainerMatroska {
		return "mkv"
	}
	if container == ContainerFMP4 {
		return "m4s"
	}
	return "ts"
}

// segmentFile is the on-disk name of segment n.
func segmentFile(n int, ext string) string { return fmt.Sprintf("%05d.%s", n, ext) }

func secs(d time.Duration) string {
	return strconv.FormatFloat(d.Seconds(), 'f', 3, 64)
}

// usesHW reports whether the run encodes video on hardware.
func (s runSpec) usesHW() bool {
	if !s.Decision.EncodesVideo(s.Info) || s.Accel.Name == "" || s.Accel.Name == AccelNone {
		return false
	}
	enc, hw := s.videoEncoder()
	return hw && enc != ""
}

func (s runSpec) videoEncoder() (string, bool) {
	codec := s.Decision.VideoCodec
	if s.Accel.Name == AccelVAAPI && codec == "hevc" && s.Accel.VAAPIQualityRC[vaapiMain10] == "" {
		if v := s.Info.Video(); v != nil && planPicture(s, v, codec).tenBit {
			return videoEncoder(codec, core.HWAccel{}, s.Features)
		}
	}
	if s.Accel.Name == AccelAMF && codec == "hevc" && !s.Accel.AMFMain10 {
		if v := s.Info.Video(); v != nil && planPicture(s, v, codec).tenBit {
			return videoEncoder(codec, core.HWAccel{}, s.Features)
		}
	}
	return videoEncoder(codec, s.Accel, s.Features)
}

// videoEncoder picks the encoder for a target codec: the confirmed hardware
// encoder when there is one, else libx264/libx265.
func videoEncoder(codec string, accel core.HWAccel, f features) (name string, hw bool) {
	if codec == "" {
		codec = "h264"
	}
	if accel.Name != "" && accel.Name != AccelNone {
		suffix := accel.Name
		hwName := codec + "_" + suffix
		if contains(accel.Encoders, hwName) {
			return hwName, true
		}
	}
	switch codec {
	case "hevc":
		// A missing encoder list is not permission to assume libx265 exists.
		if f.hasEncoder("libx265") {
			return "libx265", false
		}
		return "libx264", false // no HEVC encoder at all: caller asked for the impossible
	default:
		return "libx264", false
	}
}

// warnVideoEncoderFallback logs the otherwise silent HEVC->H.264 fallback
// in videoEncoder: HEVC was requested but neither a hardware HEVC encoder
// nor libx265 is available, so the run encodes libx264 instead. It is a
// no-op for every other encoder choice. It reports whether it warned so
// the per-session caller can latch it to at most once per session
// (videoEncoder itself is pure and runs several times per run).
func warnVideoEncoderFallback(log *slog.Logger, codec string, accel core.HWAccel, f features) bool {
	if log == nil || codec != "hevc" {
		return false
	}
	if enc, hw := videoEncoder(codec, accel, f); !hw && enc == "libx264" {
		log.Warn("HEVC requested but no HEVC encoder available; falling back to libx264",
			"requestedCodec", codec, "encoder", enc)
		return true
	}
	return false
}

// httpMuxArgs writes the negotiated progressive container to stdout.
func httpMuxArgs(s runSpec) []string {
	switch normalizeHTTPAudioContainer(s.Decision.Container) {
	case "mp3":
		return []string{"-flush_packets", "1", "-f", "mp3", "pipe:1"}
	case "aac":
		return []string{"-flush_packets", "1", "-f", "adts", "pipe:1"}
	case "mp4":
		args := []string{"-flush_packets", "1", "-f", "mp4", "-movflags", "+frag_keyframe+empty_moov+default_base_moof"}
		if s.Info.AudioOnly() {
			// There are no video keyframes to cut on. Flush an audio fragment
			// about once a second so playback can begin during the encode.
			args = append(args, "-frag_duration", "1000000")
		}
		return append(args, "pipe:1")
	case "ogg":
		return []string{"-flush_packets", "1", "-f", "ogg", "pipe:1"}
	case "opus":
		return []string{"-flush_packets", "1", "-f", "opus", "pipe:1"}
	case "webm":
		return []string{"-flush_packets", "1", "-f", "webm", "pipe:1"}
	case "flac":
		return []string{"-flush_packets", "1", "-f", "flac", "pipe:1"}
	case "wav":
		return []string{"-flush_packets", "1", "-f", "wav", "pipe:1"}
	case ContainerMPEGTS:
		return []string{"-flush_packets", "1", "-f", "mpegts", "pipe:1"}
	default:
		return []string{"-flush_packets", "1", "-f", "matroska", "pipe:1"}
	}
}

// buildArgs assembles the ffmpeg command line for a run: HLS, or DASH
// when the spec says so.
func buildArgs(s runSpec) []string {
	args := buildCodecArgs(s)
	if s.Protocol == core.ProtocolHTTP {
		return append(args, httpMuxArgs(s)...)
	}
	if s.Protocol == core.ProtocolDASH {
		return appendSoftSubtitleOutput(append(args, dashMuxArgs(s)...), s)
	}
	if audio := findStream(s.Info, s.Decision.AudioStream, "audio"); audio != nil && audio.Language != "" {
		tag, _ := language.Parse(audio.Language)
		base, _ := tag.Base()
		if code := base.ISO3(); code != "und" {
			args = append(args, "-metadata:s:a:0", "language="+code)
		}
	}
	if s.Decision.Container == ContainerMPEGTS {
		var segmentOptions []string
		if s.Decision.EncodesVideo(s.Info) && s.Decision.AudioCopy && !s.LiveInput && !s.LoopInput && !s.RTXTimeline && s.ChunkDir == "" && len(s.KeyTimes) == 0 && (!s.AuthoredTimeline || s.RampClock) {
			if encoder, _ := videoEncoder(s.Decision.VideoCodec, s.Accel, s.Features); encoder == "h264_nvenc" {
				_, _, reorder := nvencFramePlan(s)
				if reorder == 0 {
					// With no video reorder, negative copied-audio priming
					// otherwise shifts only the initial child muxer's clock.
					// Keep the planned zero-reorder clock on every run.
					segmentOptions = append(segmentOptions, "avoid_negative_ts=disabled")
				}
			}
		}
		if s.RTXTimeline {
			// Copied audio keeps the native clock unchanged. Encoded audio
			// instead needs the shared priming shift below, even at zero delay.
			args = append(args, "-muxdelay", "0", "-muxpreload", "0")
			segmentOptions = append(segmentOptions, "mpegts_copyts=1")
			if !s.encodesAudio() {
				segmentOptions = append(segmentOptions, "avoid_negative_ts=disabled")
			}
		}
		if s.AdaptiveHLS {
			// Copy and encode can have different DTS reorder delays. Keep
			// the child muxer from applying a different shift to each rung.
			segmentOptions = append(segmentOptions, "avoid_negative_ts=disabled")
		} else if s.encodesAudio() {
			// Normalize in the child muxer, including zero-delay RTX fallback.
			// Otherwise encoder priming can wrap into the 33-bit TS clock.
			segmentOptions = append(segmentOptions, "avoid_negative_ts=make_non_negative")
		}
		if s.Start > 0 || (s.LiveInput && s.StartSeg > 0) {
			// A new muxer resets each PID's continuity counter. Mark that reset
			// in-band so a decoder retaining buffered TS does not flag the first
			// replacement packet as corrupt. Media timestamps remain unchanged.
			segmentOptions = append(segmentOptions, "mpegts_flags=+initial_discontinuity")
		}
		if len(segmentOptions) > 0 {
			args = append(args, "-hls_segment_options", strings.Join(segmentOptions, ":"))
		}
	}

	if runtime.GOOS == "windows" && s.Decision.Container == ContainerFMP4 && s.InitName != "" && !filepath.IsAbs(s.InitName) {
		// Windows FFmpeg otherwise resolves this against the process's
		// working directory, which is the session root even for lower rungs.
		s.InitName = filepath.Join(s.Dir, s.InitName)
	}
	// Interleave copied audio by the planned encoder delay (two frames for
	// the historic x264 mux clock) so an HLS cut closes with audio reaching
	// the video boundary. Otherwise restarting at that boundary drops the
	// ~80ms of audio left in the next old fragment (at 24fps).
	if s.AdaptiveHLS {
		if lead := adaptiveAudioPreload(s); lead > 0 {
			args = append(args, "-audio_preload", strconv.FormatInt(lead.Microseconds(), 10))
		}
	} else if s.Decision.Container == ContainerFMP4 && s.Decision.EncodesVideo(s.Info) && s.Decision.AudioCopy {
		if v := s.Info.Video(); v != nil && v.FrameRate >= 1 && !v.VariableFrameRate {
			encoder, _ := videoEncoder(s.Decision.VideoCodec, s.Accel, s.Features)
			preloadFrames := 2
			preloadFPS := v.FrameRate
			if encoder == "h264_nvenc" {
				_, _, preloadFrames = nvencFramePlan(s)
				preloadFPS = hlsOutputFPS(s)
			}
			if encoder == "libx264" || encoder == "h264_nvenc" {
				args = append(args, "-audio_preload", strconv.FormatInt(int64(math.Ceil(float64(preloadFrames)*1_000_000/preloadFPS)), 10))
			}
		}
	}
	args = append(args, hlsMuxArgs(s)...)
	if path, ok := s.adtsConfigOutput(); ok {
		// The first copied ADTS frame, flushed as soon as it is muxed: the
		// session builds the init's AudioSpecificConfig from it when the
		// HLS muxer wrote the init before any audio arrived
		// (fmp4_codec_config.go).
		a := findStream(s.Info, s.Decision.AudioStream, "audio")
		args = append(args, "-map", inputStream(s, a), "-c:a", "copy", "-frames:a", "1", "-flush_packets", "1", "-f", "adts", path)
	}
	return appendSoftSubtitleOutput(args, s)
}

// Compensate decode reordering during mux interleaving so an audio cut is
// tied to the video presentation boundary, even when the adjacent variants
// use different numbers of B-frames.
func adaptiveAudioPreload(s runSpec) time.Duration {
	fps := hlsOutputFPS(s)
	if fps <= 0 || findStream(s.Info, s.Decision.AudioStream, "audio") == nil {
		return 0
	}
	frames := 0.0
	if s.Decision.VideoCopy {
		frames = math.Round(s.AdaptiveCopyDecodeLead.Seconds() * fps)
	} else if encoder, hardware := s.videoEncoder(); !hardware {
		switch encoder {
		case "libx264":
			frames = float64(h264ReorderFrames(s))
		case "libx265":
			frames = 2
		}
	}
	return time.Duration(math.Ceil(frames*1_000_000/fps)) * time.Microsecond
}

// inputStream is the stream specifier mapping st from input 0. A live HLS
// input is numbered by what FFmpeg's demuxer meets: subtitle renditions,
// PIDs a provider's encoder declares but never fills, programs that change
// at an ad break or encoder switch. The probe's absolute index can then name
// a different stream, or none, in the next run ("[0:3] matches no streams"
// looped a relay's re-encode for minutes), so such an input is mapped by
// its position among the streams of its type.
func inputStream(s runSpec, st *core.StreamInfo) string {
	if !s.LiveInput || s.Info.Container != "hls" || (st.Type != "video" && st.Type != "audio") {
		return fmt.Sprintf("0:%d", st.Index)
	}
	n := 0
	for _, o := range s.Info.Streams {
		if o.Type == st.Type && o.Index < st.Index {
			n++
		}
	}
	return fmt.Sprintf("0:%s:%d", st.Type[:1], n)
}

// adtsAAC reports AAC whose packets carry ADTS headers and no out-of-band
// AudioSpecificConfig (MPEG-TS, HLS, raw AAC).
func adtsAAC(info core.MediaInfo, a *core.StreamInfo) bool {
	return a != nil && a.Codec == "aac" && (info.Container == "mpegts" || info.Container == "aac" || info.Container == "hls")
}

// adtsConfigOutput is the side file a plain HLS fMP4 run copying ADTS AAC
// writes its first audio frame to (see fmp4_codec_config.go).
func (s runSpec) adtsConfigOutput() (string, bool) {
	if s.AudioConfigName == "" || s.Protocol != core.ProtocolHLS || s.Decision.Container != ContainerFMP4 || !s.Decision.AudioCopy || s.ChunkDir != "" {
		return "", false
	}
	a := findStream(s.Info, s.Decision.AudioStream, "audio")
	if s.SilenceAudio || !adtsAAC(s.Info, a) {
		return "", false
	}
	return filepath.Join(s.Dir, s.AudioConfigName), true
}

func appendSoftSubtitleOutput(args []string, s runSpec) []string {
	for _, track := range s.Info.Streams {
		if path := s.TextSubtitlePaths[track.Index]; path != "" {
			args = append(args, "-map", fmt.Sprintf("0:%d", track.Index), "-c:s", "ass", "-f", "ass", "-ignore_readorder", "1", "-flush_packets", "1", path)
		}
	}
	if s.SoftSubtitlePath == "" {
		return args
	}
	return append(args, "-map", fmt.Sprintf("0:%d", s.SoftSubtitleIndex), "-c:s", "ass", "-f", "ass", "-ignore_readorder", "1", "-flush_packets", "1", s.SoftSubtitlePath)
}

// Segmented Matroska carries parameter sets only in the header's
// CodecPrivate, and Plex's native player keeps the header it opened with:
// one EXT-X-MAP, never refetched. A failover to an encode with different
// SPS/PPS then decodes against the old ones. Repeating them in-band at
// every keyframe reconfigures the open decoder. These filters only add
// parameter sets from extradata; HEVC needs a complete hvcC record.
// Annex B and in-band-only sources already carry their own parameter sets;
// matroskaenc stores the packets length-prefixed and still writes the
// avcC/hvcC CodecPrivate.
func matroskaCopyParameterSets(d core.Decision, v *core.StreamInfo) string {
	if d.Container != ContainerMatroska {
		return ""
	}
	switch v.Codec {
	case "hevc":
		if v.HEVCParameterSets {
			return "hevc_mp4toannexb"
		}
	case "h264":
		return "h264_mp4toannexb"
	}
	return ""
}

// mp4CopyParameterSets returns the bitstream filter that rebuilds the
// decoder configuration record of a copied stream whose source record lacks
// its parameter sets (they travel only in-band). The MP4 muxers write the
// avc1/hvc1 sample entry, which promises a complete record; with an empty one
// AVPlayer fetches the init and first segment, cannot configure its decoder,
// and stops. The *_metadata filters parse the stream and publish the in-band
// parameter sets as new extradata before the muxer writes its header.
func mp4CopyParameterSets(v *core.StreamInfo) string {
	if v == nil || !v.InBandParameterSets {
		return ""
	}
	switch v.Codec {
	case "h264":
		return "h264_metadata"
	case "hevc":
		return "hevc_metadata"
	}
	return ""
}

// rebuildParameterSets is the filter an fMP4 video-copy run uses to rebuild
// its source's in-band-only decoder configuration record, or "".
func (s runSpec) rebuildParameterSets() string {
	if s.Decision.Container != ContainerFMP4 || s.KeepSourceRecord || !s.Decision.VideoCopy {
		return ""
	}
	return mp4CopyParameterSets(s.Info.Video())
}

// buildCodecArgs is the input, stream mapping and codec part of a run's
// command line, shared by HLS and DASH.
func buildCodecArgs(s runSpec) []string {
	s.waitDecode = true
	// A card has no changing content: start its loop at zero, then place it
	// on the programme clock. Never seek through hours of repeated input.
	loopStart := s.Start
	if s.LoopInput {
		s.Start = 0
		keys := make([]time.Duration, len(s.KeyTimes))
		for i, k := range s.KeyTimes {
			keys[i] = k - loopStart
		}
		s.KeyTimes = keys
	}
	d := s.Decision
	v := s.Info.Video()
	a := findStream(s.Info, d.AudioStream, "audio")
	if s.SilenceAudio && a != nil {
		if d.AudioCopy {
			d.AudioCodec, d.AudioChannels, d.AudioSampleRate = a.Codec, a.Channels, a.SampleRate
		}
		d.AudioCopy = false
	}

	// An ADTS PCE may appear only in the source's first audio packet. Seeking
	// the input past it leaves the AAC decoder without its channel layout.
	// Prime the decoder with a short prefix, then seek the same source. When
	// that is unavailable, only local/short seeks may decode from the start.
	pceOutputSeek := pceOutputSeeks(s)
	pceInput, pcePrelude, pceBounded := "", time.Duration(0), false
	if !s.SilenceAudio {
		pceInput, pcePrelude, pceBounded = pceSeekInput(s)
	}
	segDur := s.SegDur
	if segDur <= 0 {
		segDur = DefaultSegmentDuration
	}
	container := d.Container
	if container != ContainerFMP4 {
		container = ContainerMPEGTS
	}
	transcodeVideo := v != nil && !d.VideoCopy
	vp := planVideo(s, v)

	args := []string{"-hide_banner", "-nostdin", "-loglevel", "warning", "-nostats", "-y"}
	if s.Protocol != core.ProtocolHTTP && !s.MeasuredArchive {
		args = append(args, "-progress", "pipe:1")
	}
	if transcodeVideo {
		if _, hw := s.videoEncoder(); !hw || (!vp.hwFrames && vp.graph != "") {
			w, h := outputSize(v.Width, v.Height, d.MaxHeight)
			args = append(args, "-filter_complex_threads", strconv.Itoa(min(4, softwareThreadBudget(w, h, runtime.GOMAXPROCS(0)))))
		}
	}

	// ---- input
	if pceBounded {
		protocols := "data,http,https,tcp,tls,crypto"
		if !isNetworkURL(s.Input) {
			protocols = "data,file"
		}
		args = append(args, "-format_whitelist", "concat,mpegts", "-protocol_whitelist", protocols)
	} else {
		args = append(args, inputSafetyArgs(s.Input, s.LiveInput || s.ArchiveInput)...)
	}
	var httpArgs []string
	if !pceBounded {
		httpArgs = httpInputArgs(s.Input, true)
	}
	if s.Protocol == core.ProtocolHTTP && s.InputTimeout > 0 && len(httpArgs) > 0 {
		httpArgs[1] = strconv.FormatInt(s.InputTimeout.Microseconds(), 10)
		httpArgs = append(httpArgs, "-reconnect_streamed", "1")
	}
	args = append(args, httpArgs...)
	if s.LiveInput {
		if isNetworkURL(s.Input) {
			args = append(args, "-reconnect_streamed", "1", "-reconnect_max_retries", "3")
		}
		args = append(args, "-fflags", "+discardcorrupt+genpts", "-err_detect", "ignore_err")
		if s.LiveFromBacklog {
			args = append(args, "-live_start_index", "0")
		}
	}
	if !pceBounded {
		args = appendInputHeaders(args, s.commandHeaders())
	}
	sub := matroskaSubtitle(s)
	bitmap := sub != nil && IsImageSubtitle(sub.Codec)
	if bitmap && sub.Width > 0 && sub.Height > 0 {
		// PGS packets may be minutes apart. The persisted canvas avoids
		// scanning for a subtitle packet at every seek.
		args = append(args, fmt.Sprintf("-canvas_size:%d", sub.Index), fmt.Sprintf("%dx%d", sub.Width, sub.Height))
	}
	if s.BigProbe || (bitmap && (sub.Width <= 0 || sub.Height <= 0)) {
		args = append(args, "-probesize", "50000000", "-analyzeduration", "10000000")
	} else if s.LiveKeyframeOpening && s.Info.Container == "mpegts" {
		// Match the successful live probe's initial budget. Further runs
		// restore normal analysis if this demuxer needs a longer sample.
		// Keep the packets read during analysis, including the opening IDR.
		args = append(args, "-probesize", "524288", "-analyzeduration", "500000")
	} else if s.LiveInput && s.Info.Container == "hls" {
		// FFmpeg's HLS demuxer reads a separate audio rendition a whole
		// segment at a time, so 2 s of analysis can end inside the first
		// audio segment before any video packet: "Could not find codec
		// parameters ... unspecified size", the muxer refuses its header and
		// every restart fails alike (Pluto's demuxed 5 s renditions, 3 of 3).
		// The bounds only cap the analysis; it stops once every stream is
		// known.
		args = append(args, "-probesize", "20000000", "-analyzeduration", "12000000")
	} else {
		// Persisted probe metadata is not passed to the demuxer. Even a known
		// video size/format does not prove ffmpeg can recover every mapped
		// stream parameter within 100 ms (audio can precede the first picture).
		// Keep normal analysis for copies too; otherwise a successful remux
		// can publish unknown pixel formats and broken DTS without a retry.
		args = append(args, "-probesize", "5000000", "-analyzeduration", "2000000")
	}
	if !transcodeVideo && !s.LiveInput {
		args = append(args, "-fflags", "+genpts")
	}
	if _, hw := videoEncoder(s.Decision.VideoCodec, s.Accel, s.Features); hw && s.Accel.Name == AccelQSV && s.Accel.Device != "" && transcodeVideo && !contains(vp.inputArgs, "-init_hw_device") {
		args = append(args, "-qsv_device", s.Accel.Device)
	}
	args = append(args, vp.inputArgs...)
	args = append(args, inputTimestampArgs(s)...)
	if s.LoopInput {
		args = append(args, "-stream_loop", "-1")
	}
	if s.Start > 0 && !pceOutputSeek && !s.ArchiveInput {
		seek := secs(s.Start)
		noAccurateSeek := false
		if s.CopyOrigin && d.VideoCopy {
			seek = secs(copyOriginSeek(s.Start))
			if s.Info.Container == "mpegts" || s.Info.Container == "mpeg" {
				// Unindexed timestamp seeks compare decode times and must
				// land before the keyframe packet.
				seek = secs(copyKeyframeSeek(s.Start, s.CopyOriginLead))
			}
			noAccurateSeek = true
		} else if s.HasSeekFrom {
			seek = secs(s.SeekFrom)
			noAccurateSeek = fmp4CopyDelayedMoovAudio(s, d, v, a)
		} else if lead := hlsNVENCPreroll(s); lead > 0 {
			// Keep the measured NVENC seek and its hardware-frame trim.
			seek = secs(max(0, s.Start-lead).Truncate(time.Millisecond))
		} else if start, ok := hlsAudioPreroll(s); ok {
			seek = strconv.FormatFloat(math.Max(0, math.Floor(start)-1), 'f', 0, 64)
			noAccurateSeek = true
		} else if start, ok := hlsCopiedAudioPreroll(s); ok {
			seek = strconv.FormatFloat(start, 'f', 0, 64)
			noAccurateSeek = true
		} else if fmp4CopyDelayedMoovAudio(s, d, v, a) {
			noAccurateSeek = true
		} else if lead := mpegtsSeekLead(s); lead > 0 {
			// Land before the keyframe that opens Start's GOP; the video
			// chain and encoded audio trim at Start, copied audio drops
			// packets before it.
			seek = secs(s.Start - lead)
			noAccurateSeek = true
		} else if s.Protocol == core.ProtocolHTTP && s.Info.Video() != nil && d.VideoCopy && !s.LiveInput {
			// A progressive player starts at the first picture it gets:
			// the keyframe at or before Start. Accurate seek would still
			// cut the (transcoded) audio at Start, so the stream would
			// open with up to a GOP of silent video (#650, Roku). Start
			// the audio at the same demuxer landing as the video; the
			// retained title timestamps report the true position.
			noAccurateSeek = true
		}
		if noAccurateSeek {
			args = append(args, "-noaccurate_seek")
		}
		args = append(args, "-ss", seek)
	}
	if s.httpCopyTimestamps() {
		args = append(args, "-copyts")
	}
	if pceBounded {
		args = append(args, "-f", "concat", "-safe", "0", "-i", pceInput)
	} else {
		args = append(args, "-i", s.Input)
	}
	if s.LoopInput {
		args = append(args, "-t", secs(s.Info.Duration-loopStart))
	}
	textSub := matroskaSubtitle(s)
	if textSub != nil && textSub.External && textSub.ExternalURL != "" {
		// A sidecar file is a second input. Without the same -ss, its cues
		// stay on the title's zero while output_ts_offset places the video
		// at the resume point, and the Matroska muxer holds the picture
		// waiting to interleave them.
		args = append(args, subtitleInputSafetyArgs()...)
		if s.Start > 0 {
			args = append(args, "-ss", secs(s.Start))
		}
		args = append(args, "-i", textSub.ExternalURL)
	}
	silenceInput := 1
	if textSub != nil && textSub.External && textSub.ExternalURL != "" {
		silenceInput++
	}
	// Plex for Android opens subtitle format id 2 (video, audio, subtitle).
	// A muxed subtitle with no mapped audio would land at 1. Silence fills
	// that slot for this client only; every other command stays unchanged.
	androidGap := androidSubtitleSlot(s, v, a, textSub)
	if s.SilenceAudio && a != nil {
		layout := fmt.Sprintf("%dc", decisionAudioChannels(d, a))
		if s.Decision.AudioCopy {
			switch a.ChannelLayout {
			case "mono", "stereo", "2.1", "3.0", "4.0", "quad", "5.0", "5.0(side)", "5.1", "5.1(side)", "6.1", "7.1", "7.1(wide)":
				layout = a.ChannelLayout
			}
		}

		args = append(args, "-re", "-f", "lavfi", "-i", fmt.Sprintf("anullsrc=r=%d:cl=%s", decisionAudioRate(d), layout))
	}
	if androidGap {
		ch := decisionAudioChannels(d, nil)
		spec := fmt.Sprintf("anullsrc=r=%d:cl=%dc", decisionAudioRate(d), ch)
		// Title-clock runs keep source PTS. Shift this input with them, or
		// the muxer waits on silence that starts at zero.
		if s.titleClock() && s.Start > 0 {
			args = append(args, "-itsoffset", secs(s.Start))
		}
		// anullsrc does not end. Bound it to the probed tail so a finite
		// title is not held open by the generator.
		if remain := s.Info.Duration - s.Start; remain > 0 {
			args = append(args, "-t", secs(remain))
		}
		args = append(args, "-f", "lavfi", "-i", spec)
	}
	if pceOutputSeek {
		// Output seeking rebases packet timestamps even with -copyts. Put
		// the result back on the title clock used by the segment slotter.
		seek := s.Start
		if pceBounded {
			seek = pcePrelude
		}
		args = append(args, "-ss", secs(seek), "-output_ts_offset", secs(s.Start))
	}

	if s.ArchiveInput {
		trim := s.ArchiveTrim
		if !s.ArchiveRetuned {
			trim += s.Start
		}
		if trim > 0 {
			args = append(args, "-ss", secs(trim))
		}
		if remain := s.Info.Duration - s.Start; remain > 0 {
			args = append(args, "-t", secs(remain))
		}
	}

	// ---- mapping
	if v != nil {
		if transcodeVideo && vp.graph != "" {
			args = append(args, "-filter_complex", vp.graph, "-map", "[vout]")
		} else {
			args = append(args, "-map", inputStream(s, v))
		}
	}
	if a != nil {
		if s.SilenceAudio {
			args = append(args, "-map", fmt.Sprintf("%d:a:0", silenceInput))
		} else {
			args = append(args, "-map", inputStream(s, a))
		}
	} else if androidGap {
		args = append(args, "-map", fmt.Sprintf("%d:a:0", silenceInput))
	}
	args = append(args, "-map_metadata", "-1", "-map_chapters", "-1", "-dn")
	switch {
	case textSub != nil && textSub.External && textSub.ExternalURL != "":
		args = append(args, "-map", "1:0", "-c:s", matroskaSubtitleCodec(textSub.Codec))
		args = append(args, matroskaSubtitleTrackArgs(textSub)...)
	case textSub != nil:
		// The primary -ss applies to this stream too, so its cues share
		// the run clock that output_ts_offset then places on the title.
		args = append(args, "-map", fmt.Sprintf("0:%d", textSub.Index), "-c:s", matroskaSubtitleCodec(textSub.Codec))
		args = append(args, matroskaSubtitleTrackArgs(textSub)...)
	default:
		args = append(args, "-sn")
	}

	if bitmap {
		// Sparse bitmap cues must not hold video/audio in the interleaver
		// for FFmpeg's default ten seconds while waiting for another cue.
		args = append(args, "-max_interleave_delta", "1000000")
	}

	// ---- video
	if v != nil {
		if d.VideoCopy {
			args = append(args, "-c:v", "copy")
			// A copied stream can carry a coarse demuxer time base. Explicitly
			// retain its rate in Matroska DefaultDuration instead of the muxer's
			// guessed 30fps. This does not duplicate or drop copied packets.
			if d.AndroidMatroskaHLS && container == ContainerMatroska && v.FrameRate > 0 && !v.VariableFrameRate {
				args = append(args, "-r:v", strconv.FormatFloat(v.FrameRate, 'f', 6, 64))
			}
			if d.StripDolbyVision {
				filter := "dovi_rpu=strip=1"
				if v.DolbyVisionProfile == 7 {
					// Profile 7 can carry many enhancement-layer NALs in one
					// access unit. Remove all of them, not just the trailing
					// RPU handled by older dovi_rpu implementations. The
					// HDR10 base NALs remain byte-for-byte unchanged.
					filter += ",filter_units=remove_types=62|63"
				}
				if ps := matroskaCopyParameterSets(d, v); ps != "" {
					filter += "," + ps
				}
				if ps := s.rebuildParameterSets(); ps != "" {
					filter += "," + ps
				}
				args = append(args, "-bsf:v", filter)
			} else if ps := matroskaCopyParameterSets(d, v); ps != "" {
				args = append(args, "-bsf:v", ps)
			} else if ps := s.rebuildParameterSets(); ps != "" {
				args = append(args, "-bsf:v", ps)
			}
			if container == ContainerFMP4 && v.Codec != "hevc" {
				tag := "0"
				if v.Codec == "h264" {
					tag = "avc1"
				}
				args = append(args, "-tag:v", tag)
			}
			if v.Codec == "hevc" && container == ContainerFMP4 {
				tag := "hvc1"
				if v.DolbyVision && v.DolbyVisionProfile == 5 {
					tag = "dvh1"
				}
				args = append(args, "-tag:v", tag)
			}
			if v.DolbyVision && !d.StripDolbyVision && container == ContainerFMP4 {
				args = append(args, "-strict", "unofficial") // write the dvcC box
			}
		} else {
			args = append(args, vp.encodeArgs...)
			args = append(args, videotoolboxCaptionArgs(v, vp.encodeArgs)...)
			if d.Container == ContainerMatroska || s.InBandHeaders {
				// Encoders emit Annex B with the global header as extradata;
				// matroskaenc converts both to length-prefixed form.
				args = append(args, "-bsf:v", "dump_extra=freq=keyframe")
			}
			if s.AdaptiveHEVCLevel > 0 && d.VideoCodec == "hevc" {
				args = appendVideoClockBSF(args, "hevc_metadata=level="+strconv.Itoa(s.AdaptiveHEVCLevel))
			}
			if len(s.KeyTimes) > 0 {
				keys := make([]string, len(s.KeyTimes))
				for i, k := range s.KeyTimes {
					keys[i] = secs(k)
				}
				// Absolute output times (unlike the expression's t, which
				// counts from the run's first frame).
				args = append(args, "-force_key_frames", strings.Join(keys, ","))
			} else if s.LiveKeyframeOpening && segDur >= time.Second {
				step := secs(min(250*time.Millisecond, segDur/8))
				expr := fmt.Sprintf("expr:if(lt(n_forced,4),gte(t,n_forced*%s),gte(t,(n_forced-3)*%s))", step, secs(segDur))
				args = append(args, "-force_key_frames", expr)
			} else {
				args = append(args, "-force_key_frames", "expr:gte(t,n_forced*"+secs(segDur)+")")
			}
		}
	}

	// ---- audio
	if a != nil {
		if d.AudioCopy {
			args = append(args, "-c:a", "copy")
			var audioFilters []string
			if s.Start > 0 {
				// Input seeking retains copied packets from the preceding
				// video keyframe. Drop audio preroll without re-encoding or
				// discarding the video keyframe required to decode a copy
				// rendition. amount=0 explicitly leaves retained bytes intact.
				// Without -copyts, input -ss rebases packet timestamps to the
				// seek point before bitstream filters run.
				dropAt := "0"
				if len(inputTimestampArgs(s)) > 0 {
					dropAt = secs(s.Start)
					if lead := hlsRestartLead(s); lead > 0 {
						dropAt = strconv.FormatFloat(hlsGridVideoStart(s, hlsOutputFPS(s))-lead.Seconds(), 'f', 9, 64)
					}
					if cutoff, ok := hlsFMP4AudioCut(s); ok {
						dropAt = strconv.FormatFloat(cutoff, 'f', 9, 64)
					}
				}
				audioFilters = append(audioFilters, "noise=amount=0:drop='lt(pts*tb,"+dropAt+")'")
			} else if container == ContainerFMP4 && (s.Protocol == "" || s.Protocol == core.ProtocolHLS) {
				// Copied audio can carry priming before title zero (for
				// example AAC in Matroska). Keep the shared video clock
				// and drop packets whose decode time would wrap in tfdt.
				audioFilters = append(audioFilters, "noise=amount=0:drop='lt(dts,0)'")
			}
			// The HLS muxer's nested MP4 writer does not auto-insert the
			// ADTS-to-ASC filter. Preserve compressed audio while moving its
			// configuration into the initialization segment. A live HLS input
			// is usually MPEG-TS (ADTS) underneath; without the filter its
			// init carries no AudioSpecificConfig and MSE players refuse it.
			// The filter passes audio that already has a config through.
			if (s.Protocol == core.ProtocolHLS || s.Protocol == core.ProtocolDASH) && container == ContainerFMP4 && adtsAAC(s.Info, a) {
				audioFilters = append(audioFilters, "aac_adtstoasc")
			}
			if len(audioFilters) > 0 {
				args = append(args, "-bsf:a", strings.Join(audioFilters, ","))
			}
			if container == ContainerFMP4 {
				tag := "0"
				if a.Codec == "aac" {
					tag = "mp4a"
				}
				args = append(args, "-tag:a", tag)
			}
		} else {
			codec := d.AudioCodec
			if codec == "" {
				codec = "aac"
			}
			ch := decisionAudioChannels(d, a)
			enc := codec
			switch codec {
			case "mp3":
				enc = "libmp3lame"
			case "opus":
				enc = "libopus"
				if s.Features.encoders != nil && !s.Features.hasEncoder("libopus") {
					enc = "opus"
				}
			}
			kbps := audioBitrateKbps(codec, ch)
			if d.AudioBitrateKbps > 0 && d.AudioBitrateKbps < kbps {
				kbps = d.AudioBitrateKbps
			}
			args = append(args, "-c:a", enc, "-ac", strconv.Itoa(ch), "-ar", strconv.Itoa(decisionAudioRate(d)))
			if codec != "flac" && !strings.HasPrefix(codec, "pcm") {
				args = append(args, "-b:a", fmt.Sprintf("%dk", kbps))
			}
			filters := append([]string(nil), d.AudioFilters...)
			if (s.CopyOrigin && d.VideoCopy) || mpegtsSeekLead(s) > 0 {
				filters = append(filters, "atrim=start="+strconv.FormatFloat(s.Start.Seconds(), 'f', 9, 64))
			}
			if start, ok := hlsAudioPreroll(s); ok {
				rate := decisionAudioRate(d)
				// Coarse demuxer clocks round packet PTS. Recover the decoded
				// frame grid before resampling, retaining source codec padding.
				// The first frame may be shortened by decoder priming.
				if a.SampleRate > 0 {
					filters = append(filters, fmt.Sprintf("asettb=1/%d,asetpts='if(eq(N,0),PTS,round((PTS+%d)/NB_SAMPLES)*NB_SAMPLES-%d)',atrim=start=%.0f", a.SampleRate, a.DecodedPadding, a.DecodedPadding, math.Floor(start)))
				}
				filters = append(filters, fmt.Sprintf("aresample=%d,atrim=start=%.9f,asettb=1/%d,asetpts=N+%d", rate, start, rate, int64(math.Round(start*float64(rate)))))
				cut := hlsAudioRestartCut(s)
				args = append(args, "-bsf:a", fmt.Sprintf("noise=amount=0:drop='lt(pts*tb,%.9f)'", cut))
			} else if codec == "aac" && container == ContainerFMP4 && (s.Protocol == "" || s.Protocol == core.ProtocolHLS || s.Protocol == core.ProtocolDASH) {
				// Coarse source clocks (e.g. Matroska milliseconds) can put
				// the next AAC DTS before the previous fragment's sample end.
				// movenc then rejects the duration and clears PTS. async=1
				// stamps from decoded samples while retaining the first PTS
				// and filling/trimming real gaps, without rebasing the title
				// clock or changing encoder priming. Warmed preroll above
				// already establishes its own exact sample grid.
				filters = append(filters, fmt.Sprintf("aresample=%d:async=1", decisionAudioRate(d)))
			}
			if s.AdaptiveHLS && (s.Start > 0 || container == ContainerFMP4) {
				// A fresh AAC encoder emits priming before the common cut.
				// At title zero it can wrap the unsigned MP4 decode time.
				// Drop pre-cut packets while keeping each rung on the title clock.
				args = append(args, "-bsf:a", fmt.Sprintf("noise=amount=0:drop='lt(pts*tb,%.9f)'", s.Start.Seconds()))
			}
			if s.AudioGainDB != 0 {
				filters = append(filters, fmt.Sprintf("volume=%.1fdB", s.AudioGainDB))
				if s.AudioGainDB > 0 {
					filters = append(filters, "alimiter=limit=0.891251:level=false:latency=true")
				}
			}
			if len(filters) > 0 {
				args = append(args, "-af", strings.Join(filters, ","))
			}
			if enc == "opus" {
				args = append(args, "-strict", "-2")
			}
		}
	} else if androidGap {
		args = append(args, androidSilenceCodecArgs(s)...)
	}

	if s.LoopInput {
		args = append(args, "-output_ts_offset", secs(loopStart))
	}
	// The TS child muxer adds twice its default muxdelay (1.4s), then
	// shifts a zero-origin encoder's negative DTS to zero. A positive-origin
	// restart does not receive that second shift. Restore it explicitly,
	// retaining the initial run's clock and its copied-audio segment cutoff.
	lead := hlsRestartLead(s)
	if fastLead := hlsFastStartClock(s); fastLead > 0 {
		lead = fastLead
		// setts defaults its unspecified PTS expression to TS (the packet DTS).
		// Shift only decode time; presentation time must retain source order.
		args = appendVideoClockBSF(args, "setts=pts=PTS:dts=DTS-"+strconv.FormatFloat(fastLead.Seconds(), 'f', 9, 64)+"/TB")
	}
	lead = max(lead, hlsEncodedClockLead(s))
	if s.ArchiveRetuned {
		// Each fetched range starts a fresh input clock. Publish it at the
		// original segment position on the VOD timeline.
		lead += s.Start
	}
	if lead > 0 {
		args = append(args, "-output_ts_offset", strconv.FormatFloat(lead.Seconds(), 'f', 9, 64))
	}
	return args
}

// hlsEncodedClockLead fixes the mux clock before any packets arrive. Using
// the same encoder plan for every run and rendition keeps priming and video
// reorder from causing a title-zero-only shift in the nested MP4 muxer.
func hlsEncodedClockLead(s runSpec) time.Duration {
	if s.AdaptiveHLS || !s.encodesAudio() || !s.Decision.EncodesVideo(s.Info) || s.LoopInput || s.LiveInput || s.RTXTimeline || s.Decision.Container != ContainerFMP4 || (s.Protocol != "" && s.Protocol != core.ProtocolHLS) {
		return 0
	}
	codec := s.Decision.AudioCodec
	priming := 0.0
	switch codec {
	case "", "aac":
		priming = 1024.0 / float64(decisionAudioRate(s.Decision))
	case "opus":
		if s.Features.encoders == nil || s.Features.hasEncoder("libopus") {
			priming = 0.0065
		}
	}
	if priming == 0 {
		return 0
	}
	encoder, _ := videoEncoder(s.Decision.VideoCodec, s.Accel, s.Features)
	if encoder != "libx264" && encoder != "h264_nvenc" {
		return 0
	}
	if s.RampClock {
		s.FastStart = false
	}
	if fps := hlsOutputFPS(s); fps > 0 {
		priming = math.Max(priming, float64(h264ReorderFrames(s))/fps)
	}
	return time.Duration(math.Ceil(priming * float64(time.Second)))
}

// hlsAudioPreroll warms the AAC encoder on its original sample grid. Only
// replacement runs change: the initial encode's bytes and mux clock are retained.
// One second of encoder preroll covers AAC overlap/lookahead. Input decode
// starts one further integer second earlier to warm decoder/resampler state.
func hlsAudioPreroll(s runSpec) (float64, bool) {
	if s.Start <= 0 || s.Decision.AudioCopy || s.SilenceAudio || s.LiveInput || s.LoopInput || s.RTXTimeline || !s.Decision.EncodesVideo(s.Info) || s.ChunkDir != "" || len(s.KeyTimes) > 0 || (s.Protocol != core.ProtocolHLS && s.Protocol != core.ProtocolDASH) || (s.Decision.Container != ContainerMPEGTS && s.Decision.Container != ContainerFMP4) || (s.Decision.AudioCodec != "" && s.Decision.AudioCodec != "aac") {
		return 0, false
	}
	if a := findStream(s.Info, s.Decision.AudioStream, "audio"); a == nil || a.SampleRate <= 0 {
		return 0, false
	}
	enc, _ := videoEncoder(s.Decision.VideoCodec, s.Accel, s.Features)
	if enc != "libx264" || hlsOutputFPS(s) <= 0 {
		return 0, false
	}
	rate := float64(decisionAudioRate(s.Decision))
	return math.Max(0, math.Floor((s.Start.Seconds()-1)*rate/1024)*1024/rate), true
}

// A copied AAC packet needed after the HLS mux cut can precede the nominal
// video seek. MP4 input seeking may otherwise discard it before the audio BSF
// sees it, even though the BSF's reorder-adjusted cutoff is correct. Decode a
// bounded earlier prefix and trim video separately; keep the existing exact AU
// cutoff and all fresh-start arguments.
func hlsCopiedAudioPreroll(s runSpec) (float64, bool) {
	// Hardware plans keep their separately measured input and mux clocks.
	if enc, _ := videoEncoder(s.Decision.VideoCodec, s.Accel, s.Features); enc != "libx264" {
		return 0, false
	}
	if s.Start <= 0 || !s.Decision.AudioCopy || s.SilenceAudio || s.LiveInput || s.LoopInput || s.RTXTimeline || !s.Decision.EncodesVideo(s.Info) || s.ChunkDir != "" || len(s.KeyTimes) > 0 || (s.Protocol != "" && s.Protocol != core.ProtocolHLS) {
		return 0, false
	}
	if a := findStream(s.Info, s.Decision.AudioStream, "audio"); a == nil || a.Codec != "aac" {
		return 0, false
	}
	cut := s.Start.Seconds()
	if lead := hlsRestartLead(s); lead > 0 {
		cut = hlsGridVideoStart(s, hlsOutputFPS(s)) - lead.Seconds()
	}
	if boundary, ok := hlsFMP4AudioCut(s); ok {
		cut = boundary
	}
	if cut >= s.Start.Seconds() {
		return 0, false
	}
	return math.Max(0, math.Floor(cut)-1), true
}

// pceOutputSeeks reports a run that seeks on the output side because its
// ADTS program config may appear only in the source's first audio packet.
func pceOutputSeeks(s runSpec) bool {
	d := s.Decision
	a := findStream(s.Info, d.AudioStream, "audio")
	return !s.SilenceAudio && s.Protocol == core.ProtocolHLS && d.Container != ContainerMatroska && s.Start > 0 && s.Info.Container == "mpegts" && a != nil && a.AACProgramConfig && !d.AudioCopy
}

// mpegtsSeekLeadDuration covers a Blu-ray or broadcast GOP plus its
// reorder delay.
const mpegtsSeekLeadDuration = 2 * time.Second

// mpegtsSeekLead is how far before Start an encoded MPEG-TS run seeks its
// input. MPEG-TS has no keyframe index: a timestamp seek lands on the last
// packet whose DTS is at or before the target, which is usually just after
// the keyframe opening Start's GOP. It always is for a Blu-ray chapter mark,
// an I-frame whose DTS precedes its PTS. The decoder then drops everything to
// the next keyframe, up to a GOP late, and the forced keyframes of the
// opening segments collapse into one longer segment that no longer matches
// the published timeline. Runs that already seek early (encoded or copied
// audio preroll, NVENC) and copies keep their own seeks.
//
// Chunked runs need it most: their first chunk then opens up to a GOP after
// Start and spans the short opening segments, so the session serves it as
// the first segment and the next ones as empty fragments whose decode time
// runs backwards. AVPlayer refetches them, switches rungs and gives up (a
// Blu-ray chapter through the VAAPI tone map). Their forced keyframes are
// absolute -copyts times, which the earlier seek does not move.
func mpegtsSeekLead(s runSpec) time.Duration {
	d := s.Decision
	if s.Start <= 0 || s.Info.Container != "mpegts" || !d.EncodesVideo(s.Info) || len(inputTimestampArgs(s)) == 0 ||
		s.LiveInput || s.LoopInput || s.ArchiveInput || s.RTXTimeline ||
		s.CopyOrigin || s.HasSeekFrom || pceOutputSeeks(s) || hlsNVENCPreroll(s) > 0 {
		return 0
	}
	if _, ok := hlsAudioPreroll(s); ok {
		return 0
	}
	if _, ok := hlsCopiedAudioPreroll(s); ok {
		return 0
	}
	return min(s.Start, mpegtsSeekLeadDuration)
}

// fmp4CopyDelayedMoovAudio reports whether an HLS fMP4 copy-video restart
// encodes audio to AC-3 or E-AC-3. FFmpeg's movenc delays dec3/dac3 until it
// parses an encoded audio packet, while default accurate_seek discards decoded
// audio up to -ss even though copied video begins at the preceding keyframe; a
// video keyframe whose DTS precedes -ss then cuts the first chunk before any
// audio packet arrives ("Cannot write moov atom before EAC3 packets parsed").
// Starting decoded audio at the demuxer seek point with copied video gives the
// muxer audio before the first cut, and collectChunks drops preroll chunks.
func fmp4CopyDelayedMoovAudio(s runSpec, d core.Decision, v, a *core.StreamInfo) bool {
	if v == nil || !d.VideoCopy || a == nil || d.AudioCopy || s.SilenceAudio || s.LiveInput || s.LoopInput {
		return false
	}
	if d.Container != ContainerFMP4 || (s.Protocol != "" && s.Protocol != core.ProtocolHLS) {
		return false
	}
	return d.AudioCodec == "eac3" || d.AudioCodec == "ac3"
}

func hlsAudioRestartCut(s runSpec) float64 {
	if s.Protocol == core.ProtocolDASH {
		rate := float64(decisionAudioRate(s.Decision))
		return math.Floor(s.Start.Seconds()*rate/1024) * 1024 / rate
	}
	fps := hlsOutputFPS(s)
	clockSpec := s
	if s.RampClock {
		clockSpec.FastStart = false
	}
	_, _, _, delay := x264FramePlan(clockSpec)
	return hlsGridVideoStart(s, fps) - float64(delay)/fps
}

// hlsRestartLead retains the planned H264 mux clock across restarts.
// Fast-start fMP4 also carries the ramp origin into every steady run; its
// edit-list correction already handles the encoder reorder difference.

// Copies, unplanned encoders, live, alternate muxers and unknown clocks retain
// their existing arguments. Chunked/keyframe-planned runs are slotted on their
// own authored timeline and must not receive a uniform-grid mux shift.
// NVENC delay comes from its explicit B-frame plan, never the driver preset.
func hlsRestartLead(s runSpec) time.Duration {
	_, encodedAudio := hlsAudioPreroll(s)
	if (s.AuthoredTimeline && !s.RampClock && !encodedAudio) || s.ChunkDir != "" || len(s.KeyTimes) > 0 || s.Start <= 0 || s.LiveInput || s.LoopInput || s.RTXTimeline || s.Protocol == core.ProtocolDASH || s.Protocol == core.ProtocolHTTP || (s.Decision.Container != ContainerMPEGTS && !(s.RampClock && s.Decision.Container == ContainerFMP4)) || !s.Decision.EncodesVideo(s.Info) || (!s.Decision.AudioCopy && !encodedAudio) {
		return 0
	}
	v := s.Info.Video()
	if v == nil || v.FrameRate < 1 {
		return 0
	}
	enc, _ := videoEncoder(s.Decision.VideoCodec, s.Accel, s.Features)
	if enc != "libx264" && enc != "h264_nvenc" {
		return 0
	}
	if enc == "h264_nvenc" && s.Decision.Container != ContainerMPEGTS {
		return 0
	}
	if enc == "libx264" && s.FastStart && hlsFastStartClock(s) == 0 {
		return 0
	}
	fps := hlsOutputFPS(s)
	if fps <= 0 {
		return 0
	}
	clockSpec := s
	if s.FastStart {
		clockSpec.FastStart = false
	}
	delay := h264ReorderFrames(clockSpec)
	return time.Duration(math.Round(float64(delay) / fps * float64(time.Second)))
}

// hlsNVENCPreroll retains the copied audio preceding an NVENC TS boundary.
// Seeking exactly to the video keyframe can omit that audio before the BSF
// sees it. The same planned lead bounds input preroll and the audio cutoff.
func hlsNVENCPreroll(s runSpec) time.Duration {
	enc, _ := videoEncoder(s.Decision.VideoCodec, s.Accel, s.Features)
	if enc != "h264_nvenc" {
		return 0
	}
	return hlsRestartLead(s)
}

// The HLS cut compares audio DTS with video DTS, biased by audio_preload.
// Retain exactly the AUs the initial run put after that cut. In particular,
// ceil-to-microsecond preload can put an AU exactly on the nominal boundary
// in the preceding fragment; dropping only pts < Start would duplicate it.
func hlsFMP4AudioCut(s runSpec) (float64, bool) {
	if (s.AuthoredTimeline && !s.RampClock) || s.ChunkDir != "" || len(s.KeyTimes) > 0 || s.Start <= 0 || s.LiveInput || s.Decision.Container != ContainerFMP4 || !s.Decision.EncodesVideo(s.Info) || s.Protocol == core.ProtocolDASH || s.Protocol == core.ProtocolHTTP {
		return 0, false
	}
	v := s.Info.Video()
	if v == nil || v.FrameRate < 1 {
		return 0, false
	}
	enc, _ := videoEncoder(s.Decision.VideoCodec, s.Accel, s.Features)
	if enc != "libx264" && enc != "h264_nvenc" {
		return 0, false
	}
	fps := hlsOutputFPS(s)
	if fps <= 0 {
		return 0, false
	}
	clockSpec := s
	if hlsFastStartClock(s) > 0 {
		clockSpec.FastStart = false
	}
	delay := h264ReorderFrames(clockSpec)
	preload := 0.0
	if !v.VariableFrameRate {
		preloadFrames := 2
		preloadFPS := v.FrameRate
		if enc == "h264_nvenc" {
			preloadFrames = delay
			preloadFPS = fps
		}
		preload = math.Ceil(float64(preloadFrames)*1_000_000/preloadFPS) / 1_000_000
	}
	return hlsGridVideoStart(s, fps) + preload - float64(delay)/fps, true
}

// hlsFastStartClock gives the zero-reorder ramp the steady clock without
// adding B-frames or changing its low-latency encoder preset.
func hlsFastStartClock(s runSpec) time.Duration {
	if !s.RampClock || !s.FastStart || s.LiveInput || s.LoopInput || s.RTXTimeline || s.ChunkDir != "" || len(s.KeyTimes) > 0 || !s.Decision.EncodesVideo(s.Info) || (s.Decision.Container != ContainerMPEGTS && s.Decision.Container != ContainerFMP4) || (s.Protocol != "" && s.Protocol != core.ProtocolHLS) {
		return 0
	}
	enc, _ := videoEncoder(s.Decision.VideoCodec, s.Accel, s.Features)
	if enc != "libx264" {
		return 0
	}
	fps := hlsOutputFPS(s)
	if fps <= 0 {
		return 0
	}
	s.FastStart = false
	_, _, _, delay := x264FramePlan(s)
	return time.Duration(math.Round(float64(delay) / fps * float64(time.Second)))
}

func appendVideoClockBSF(args []string, filter string) []string {
	for i := len(args) - 2; i >= 0; i-- {
		if args[i] == "-bsf:v" {
			args[i+1] += "," + filter
			return args
		}
	}
	return append(args, "-bsf:v", filter)
}

// FFmpeg's HLS CFR output clock uses the reference (nominal) demuxer rate,
// not a VFR source's average rate. Negotiated -r takes precedence.
func hlsOutputFPS(s runSpec) float64 {
	v := s.Info.Video()
	if v == nil {
		return 0
	}
	fps := v.FrameRate
	if v.VariableFrameRate && v.ReferenceFrameRate == nil {
		return 0
	}
	if v.ReferenceFrameRate != nil && *v.ReferenceFrameRate >= 1 {
		fps = *v.ReferenceFrameRate
	}
	if s.Decision.H264Level > 0 && s.Decision.H264FrameRate > 0 {
		fps = s.Decision.H264FrameRate
	}
	return fps
}

// Fractional rates put the first frame at or after the authored boundary.
// Audio must follow that actual video cut, not an integer-second approximation.
func hlsGridVideoStart(s runSpec, fps float64) float64 {
	return math.Ceil(s.Start.Seconds()*fps-1e-7) / fps
}

// x264FramePlan is the single decision for preset, B-frame limit, pyramid and
// decode reorder depth. The seek clock uses exactly the encoder's decision.
func x264FramePlan(s runSpec) (preset string, bframes int, pyramid string, reorder int) {
	preset = "veryfast"
	bframes = 3
	pyramid = "normal"
	reorder = 2
	if s.FastStart {
		preset = "ultrafast"
		bframes = 0
		pyramid = "none"
		reorder = 0
	}
	if s.Decision.H264Level > 0 && !s.FastStart {
		bframes = 2
		pyramid = "none"
		reorder = 1
	}
	return
}

// nvencFramePlan pins H264 B-frames instead of inheriting driver presets.
// FFmpeg nvenc_set_timestamp uses frameIntervalP-1 (= bf) timestamp slots,
// even though the stream reports has_b_frames=2 for any nonzero B-frame count.
// The native 30fps p4 baseline has three slots (100ms); level plans use none.
func nvencFramePlan(s runSpec) (preset string, bframes, reorder int) {
	preset, bframes = "p4", 3
	if s.FastStart {
		preset = "p1"
	}
	if s.Decision.H264Level > 0 {
		bframes = 0
	}
	return preset, bframes, bframes
}

func h264ReorderFrames(s runSpec) int {
	enc, _ := videoEncoder(s.Decision.VideoCodec, s.Accel, s.Features)
	if enc == "h264_nvenc" {
		_, _, delay := nvencFramePlan(s)
		return delay
	}
	_, _, _, delay := x264FramePlan(s)
	return delay
}

// encodesAudio includes synthetic silence, which replaces even a copied track
// with an encoder and therefore introduces codec priming too.
func (s runSpec) encodesAudio() bool {
	return (!s.Decision.AudioCopy || s.SilenceAudio) && findStream(s.Info, s.Decision.AudioStream, "audio") != nil
}

// hlsMuxArgs is the HLS muxer part of a run's command line.
func hlsMuxArgs(s runSpec) []string {
	segDur := s.SegDur
	if segDur <= 0 {
		segDur = DefaultSegmentDuration
	}
	container := s.Decision.Container
	if container == ContainerMatroska {
		return matroskaHLSMuxArgs(s, segDur)
	}
	if container != ContainerFMP4 {
		container = ContainerMPEGTS
	}
	ext := segmentExt(container)
	start, segDir := s.StartSeg, s.Dir
	if s.ChunkDir != "" {
		segDur, start, segDir = s.chunkCut(), 0, s.ChunkDir
	}
	args := []string{
		"-avoid_negative_ts", "disabled",
		"-max_muxing_queue_size", "4096",
		"-f", "hls",
		"-hls_time", secs(segDur),
	}
	if s.LiveKeyframeOpening && start == 0 && segDur >= time.Second {
		// The private muxer uses an initial time only with a finite list.
		// Keep enough entries for the collector to see a connect burst.
		// FFmpeg still cuts exclusively at video keyframes.
		openingCut := 250 * time.Millisecond
		if !s.Decision.VideoCopy {
			openingCut = min(125*time.Millisecond, segDur/16)
		}
		args = append(args, "-hls_list_size", "12", "-hls_init_time", secs(openingCut))
	} else {
		args = append(args, "-hls_list_size", "0", "-hls_playlist_type", "event")
	}
	args = append(args, "-hls_flags", "temp_file", "-start_number", strconv.Itoa(start))
	if container == ContainerFMP4 {
		// frag_discont: every fragment's decode time is the media time
		// (with -copyts) rather than counted from the run's first packet,
		// so segments of a run restarted mid-playlist line up with the
		// init segment the player already holds.
		// skip_sidx: hlsenc runs the mp4 muxer in dash mode, which (to
		// keep each fragment's sidx contiguous with the last) rewrites
		// every fragment's first presentation time to the previous
		// fragment's end. That only holds for closed GOPs: an open-GOP
		// keyframe (HEVC CRA) presents after its leading pictures and
		// was moved before them. HLS does not use sidx, and the chunked
		// path already drops it from multi-chunk segments.
		options := "movflags=+frag_discont+skip_sidx"
		audioOnlyAAC := s.Info.Video() == nil && !s.Decision.AudioCopy && s.Decision.AudioCodec == "aac"
		if audioOnlyAAC {
			// MSE ignores an empty edit that delays the first AAC sample.
			// Keep this rendition's title clock in tfdt itself, without
			// depending on client edit-list support. frag_discont and the
			// inner timestamp policy below preserve the absolute clock.
			options += ":use_editlist=0"
		}
		if s.NormalizeNegativeDTS || audioOnlyAAC || (s.encodesAudio() && !s.AdaptiveHLS) {
			// Planned H264 encodes already carry a fixed priming/reorder
			// lead on every run. Keep this safety net for copied video and
			// other encoder plans, where negative priming must not wrap.
			// Unlike the automatic policy it preserves positive seek times.
			options += ":avoid_negative_ts=make_non_negative"
		}
		if s.VideoTimescale != 0 {
			options += ":video_track_timescale=" + strconv.FormatUint(uint64(s.VideoTimescale), 10)
		}
		args = append(args, "-hls_segment_type", "fmp4", "-hls_fmp4_init_filename", s.InitName,
			"-hls_segment_options", options)
	} else {
		args = append(args, "-hls_segment_type", "mpegts")
	}
	args = append(args,
		"-hls_segment_filename", filepath.Join(segDir, "%05d."+ext),
		filepath.Join(s.Dir, s.Playlist),
	)
	return args
}

// chunkCut is a chunked run's muxer segment length: short enough that the
// muxer cuts at every keyframe (it cuts at the first keyframe past
// start+k*length, k counting cuts), long enough that all-intra sources do
// not produce a file per frame.
func (s runSpec) chunkCut() time.Duration {
	if s.ChunkCut > 0 {
		return s.ChunkCut
	}
	return chunkCutFor(s.SegDur)
}

// dashMuxArgs is the DASH muxer part of a run's command line: fMP4 chunks
// per representation (video 0, audio 1) with absolute decode times
// (frag_discont), written into the run directory as
// chunk-<rep>-<n>.m4s from n=1 with init-<rep>.m4s.
func dashMuxArgs(s runSpec) []string {
	chunk := s.ChunkDur
	if chunk <= 0 {
		chunk = dashChunkDuration
	}
	var sets []string
	if s.Info.Video() != nil {
		sets = append(sets, fmt.Sprintf("id=%d,streams=v", len(sets)))
	}
	if findStream(s.Info, s.Decision.AudioStream, "audio") != nil {
		sets = append(sets, fmt.Sprintf("id=%d,streams=a", len(sets)))
	}
	return []string{
		"-avoid_negative_ts", "disabled",
		"-max_muxing_queue_size", "4096",
		"-f", "dash",
		"-dash_segment_type", "mp4",
		"-format_options", "movflags=+frag_discont",
		"-use_template", "1",
		"-use_timeline", "0",
		"-seg_duration", secs(chunk),
		"-window_size", "0",
		"-adaptation_sets", strings.Join(sets, " "),
		"-init_seg_name", dashInitPattern,
		"-media_seg_name", dashChunkPattern,
		// The dash muxer places segment files in the manifest's
		// directory, which it finds by scanning the output path for
		// '/'. A Windows path with backslashes has none, so segments
		// landed in ffmpeg's working directory instead of the run
		// directory. Forward slashes work in Windows paths too.
		filepath.ToSlash(filepath.Join(s.Dir, s.Playlist)),
	}
}

// File names ffmpeg's dash muxer writes in a run directory.
const (
	dashInitPattern  = "init-$RepresentationID$.m4s"
	dashChunkPattern = "chunk-$RepresentationID$-$Number%05d$.m4s"
)

func dashInitFile(rep int) string     { return fmt.Sprintf("init-%d.m4s", rep) }
func dashChunkFile(rep, n int) string { return fmt.Sprintf("chunk-%d-%05d.m4s", rep, n) }

func findStream(info core.MediaInfo, idx int, typ string) *core.StreamInfo {
	if idx < 0 {
		return nil
	}
	for i := range info.Streams {
		if info.Streams[i].Index == idx && info.Streams[i].Type == typ {
			return &info.Streams[i]
		}
	}
	return nil
}

// videoPlan is the decode, filter and encode part of a video transcode.
type videoPlan struct {
	inputArgs  []string
	graph      string // -filter_complex, output label [vout]
	encodeArgs []string
	hwFrames   bool
	err        error // the graph cannot be built; do not start ffmpeg
}

// displaySize is v's display size in square pixels: the coded size with
// the sample aspect ratio applied (720x480 at SAR 32:27 displays 854x480).
func displaySize(v *core.StreamInfo) (int, int) {
	if v == nil || v.Width <= 0 || v.Height <= 0 {
		return 0, 0
	}
	p := pictureOf(v)
	return (v.Width*p.sarNum + p.sarDen/2) / p.sarDen, v.Height
}

// displayOutputSize is the encoded picture size for v at a height cap, in
// square pixels. Encodes are made square-pixel (planPicture), so this is
// both the coded and the displayed size of the output.
func displayOutputSize(v *core.StreamInfo, maxH int) (int, int) {
	w, h := displaySize(v)
	return outputSize(w, h, maxH)
}

// outputSize scales (w,h) to height maxH, keeping aspect and even sizes.
func outputSize(w, h, maxH int) (int, int) {
	if w <= 0 || h <= 0 {
		if maxH > 0 {
			return even(maxH * 16 / 9), even(maxH)
		}
		return 0, 0
	}
	if maxH <= 0 || maxH >= h {
		return even(w), even(h)
	}
	nw := int(float64(w)*float64(maxH)/float64(h) + 0.5)
	return even(nw), even(maxH)
}

func even(n int) int {
	if n%2 != 0 {
		n--
	}
	if n < 2 {
		n = 2
	}
	return n
}

// cpuToneMap converts PQ/HLG to SDR BT.709 in software. zscale (zimg) is
// the accurate path when this ffmpeg has it. libplacebo, tonemapx and
// tonemap_opencl are the alternatives. There is no retag-only fallback:
// a washed-out picture is not a tone map. ok is false when none of those
// filters were probed.
func cpuToneMap(f features) (string, bool) {
	if f.hasFilter("zscale") && f.hasFilter("tonemap") {
		return "zscale=t=linear:npl=100,format=gbrpf32le,zscale=p=bt709,tonemap=tonemap=hable:desat=0,zscale=t=bt709:m=bt709:r=tv", true
	}
	if f.hasFilter("libplacebo") && !f.vaapiVulkan.unavailable() {
		return "libplacebo=tonemapping=hable:color_primaries=bt709:color_trc=bt709:colorspace=bt709:range=tv", true
	}
	if f.hasFilter("tonemapx") {
		return "tonemapx=tonemap=hable:desat=0:t=bt709:m=bt709:p=bt709:format=yuv420p", true
	}
	if f.hasFilter("tonemap_opencl") && !f.vaapiVulkan.unavailable() {
		return "format=p010le,hwupload,tonemap_opencl=tonemap=hable:desat=0:format=nv12,hwdownload,format=nv12", true
	}
	return "", false
}

// escapeFilterValue escapes a value for use inside a filter option and then
// inside a filtergraph description.
func escapeFilterValue(v string) string {
	r := strings.NewReplacer(`\`, `\\`, `'`, `\'`, `:`, `\:`)
	v = r.Replace(v)
	g := strings.NewReplacer(`\`, `\\`, `'`, `\'`, `[`, `\[`, `]`, `\]`, `,`, `\,`, `;`, `\;`)
	return g.Replace(v)
}

// androidSubtitleSlot is the Android Matroska case where a muxed subtitle
// has no audio in front of it. Direct play does not build these args.
// External sidecars are input 1 already; a silent generator would steal
// that index. No video means the subtitle cannot become output stream 2.
func androidSubtitleSlot(s runSpec, video, audio, sub *core.StreamInfo) bool {
	d := s.Decision
	return d.AndroidMatroskaHLS && d.Container == ContainerMatroska && video != nil && audio == nil && sub != nil && !sub.External
}

// androidSilenceCodecArgs encodes the placeholder track. There is no source
// audio to copy. The default matches the AAC stereo path used when a
// decision names no audio codec.
func androidSilenceCodecArgs(s runSpec) []string {
	d := s.Decision
	codec := d.AudioCodec
	if codec == "" {
		codec = "aac"
	}
	ch := decisionAudioChannels(d, nil)
	enc := codec
	switch codec {
	case "mp3":
		enc = "libmp3lame"
	case "opus":
		enc = "libopus"
		if s.Features.encoders != nil && !s.Features.hasEncoder("libopus") {
			enc = "opus"
		}
	}
	kbps := audioBitrateKbps(codec, ch)
	if d.AudioBitrateKbps > 0 && d.AudioBitrateKbps < kbps {
		kbps = d.AudioBitrateKbps
	}
	args := []string{"-c:a", enc, "-ac", strconv.Itoa(ch), "-ar", strconv.Itoa(decisionAudioRate(d)), "-b:a", fmt.Sprintf("%dk", kbps)}
	if enc == "opus" {
		args = append(args, "-strict", "-2")
	}
	return args
}

func (s runSpec) hasStagedSubtitle(sub *core.StreamInfo) bool {
	return s.SubtitleDir != "" && sub.ExternalURL == stagedSubtitlePath(s.SubtitleDir, sub.Index)
}

// matroskaSubtitle is the selected track Plex tvOS reads from
// inside segmented Matroska. Burned and non-Matroska decisions keep the
// sidecar path. A nil return means the run stays subtitle-free (-sn).
func matroskaSubtitle(s runSpec) *core.StreamInfo {
	if s.Decision.Container != ContainerMatroska || s.Decision.BurnSubtitles {
		return nil
	}
	sub := findStream(s.Info, s.Decision.SubtitleStream, "subtitle")
	if sub == nil || (!IsTextSubtitle(sub.Codec) && !IsImageSubtitle(sub.Codec)) {
		return nil
	}
	if sub.External && (!s.hasStagedSubtitle(sub) || IsImageSubtitle(sub.Codec)) {
		return nil
	}
	return sub
}

// matroskaSubtitleTrackArgs describes the one subtitle track the segments
// carry. It is the track the viewer picked, so it is flagged default:
// ExoPlayer (Plex for Android and Android TV) picks a text track by its
// default flag or its language, and the source's flags are the release's,
// not the viewer's (an English track a release leaves non-default stayed
// off, #191). -map_metadata -1 drops the source's language, which the
// track gets back, as PMS sets each mapped stream's language.
func matroskaSubtitleTrackArgs(sub *core.StreamInfo) []string {
	args := []string{"-disposition:s:0", "default"}
	if sub.Language != "" {
		args = append(args, "-metadata:s:s:0", "language="+sub.Language)
	}
	return args
}

// httpCopyTimestamps: Plex Desktop's HTTP Matroska stream keeps the
// source's timestamps from a seek or when asked.
func (s runSpec) httpCopyTimestamps() bool {
	return s.Protocol == core.ProtocolHTTP && s.Info.Video() != nil && !s.LiveInput && (s.Start > 0 || s.CopyTimestamps)
}

// titleClock reports whether this run's decoded frames carry the title's
// timestamps (-copyts) rather than starting at zero at its -ss point.
func (s runSpec) titleClock() bool {
	return len(inputTimestampArgs(s)) > 0 || s.httpCopyTimestamps()
}

// matroskaSubtitleCodec copies native Matroska subtitle codecs and
// rewrites the others to SubRip, which the segment muxer can header.
func matroskaSubtitleCodec(codec string) string {
	switch strings.ToLower(codec) {
	case "subrip", "srt", "ass", "ssa", "webvtt", "pgs", "hdmv_pgs_subtitle", "vobsub", "dvd_subtitle", "dvbsub", "dvb_subtitle":
		return "copy"
	default:
		return "srt"
	}
}

// subtitleOrdinal is the position of a stream among the subtitle streams
// (the si= option of the subtitles filter).
func subtitleOrdinal(info core.MediaInfo, idx int) int {
	n := 0
	for _, s := range info.Streams {
		if s.Type != "subtitle" || s.External {
			continue
		}
		if s.Index == idx {
			return n
		}
		n++
	}
	return 0
}

// picturePlan is the encoded picture planVideo derives from the source
// and, when present, the static-header contract.
type picturePlan struct {
	w, h     int
	scaling  bool
	tonemap  bool
	tenBit   bool
	outRange string
	convert  string
	blocked  string // owner-visible reason the colour conversion cannot be built
	pad      bool
	setSAR   string
}

// planPicture computes the encoded picture: output size, HDR handling and,
// with a contract, its depth/range/colour conversion/padding/SAR.
func planPicture(s runSpec, v *core.StreamInfo, codec string) picturePlan {
	d := s.Decision
	w, h := displayOutputSize(v, d.MaxHeight)
	// Keep HDR only where HEVC can carry the decoded picture's HDR10/HLG;
	// any other HDR picture is tone mapped (8-bit SDR output), and an SDR
	// picture (a Dolby Vision SDR base layer) never is.
	keepHDR := keepsHDR(v) && !d.ToneMap && codec == "hevc"
	pic := picturePlan{
		w: w, h: h, scaling: w > 0 && h > 0 && (w != v.Width || h != v.Height),
		tonemap: encodedRange(v) != rangeSDR && !keepHDR,
		// tenBit and outRange describe the encoded picture; without a
		// contract they follow keepHDR.
		tenBit: keepHDR, outRange: rangeSDR,
	}
	if keepHDR {
		pic.outRange = encodedRange(v)
	}
	if s.Target == nil && pic.scaling && v.Width > 0 && v.Height > 0 {
		// Encodes are square-pixel: the scale above sized the picture by
		// its display aspect, and setsar=1 makes the stream say so. The
		// scale filter would otherwise keep the source's sample aspect
		// (or a near-1 rounding of it) on a display-sized picture, and
		// TV players that size the picture from the manifest or track
		// header instead of the SAR then stretch it. A contract session
		// keeps its header's SAR instead (below).
		src := pictureOf(v)
		if n, dd := reduce(src.sarNum*v.Width*pic.h, src.sarDen*v.Height*pic.w); n != dd {
			pic.setSAR = "setsar=1/1"
		}
	}
	if t := s.Target; t != nil {
		// A static-header session: encode the contract's picture
		// whatever this source is (contract.go).
		picture := *v
		if s.PictureCrop != nil {
			picture.Width, picture.Height = s.PictureCrop.width, s.PictureCrop.height
		}
		pic.w, pic.h = t.fit(&picture)
		pic.scaling = pic.w != picture.Width || pic.h != picture.Height
		pic.pad = pic.w != t.width || pic.h != t.height
		pic.tenBit, pic.outRange = t.depth == 10, t.rng
		pic.tonemap = t.tonemaps(v)
		if t.convertsColour(v) {
			filt, ok := colourFilter(v, t, s.Features)
			if !ok {
				pic.blocked = colourUnavailableMessage()
			} else {
				pic.convert = filt
			}
		}
		// scale keeps the display aspect: its output SAR follows the source's.
		src := pictureOf(v)
		if n, dd := reduce(src.sarNum*picture.Width*pic.h, src.sarDen*picture.Height*pic.w); pic.pad || n != t.pic.sarNum || dd != t.pic.sarDen {
			pic.setSAR = fmt.Sprintf("setsar=%d/%d", t.pic.sarNum, t.pic.sarDen)
		}
	}
	return pic
}

// planFilterChain chooses the GPU or software filter chain: hardware
// decode/scale/tone-map when a pipeline applies, else the software
// convert/tone-map plus finish. size/format size, pad and format software frames.
func planFilterChain(s runSpec, v *core.StreamInfo, pic picturePlan, accel string, burn bool, size, format func([]string) []string) (inputArgs, chain []string, hwFrames bool) {
	// Software filters only: GPU scalers neither pad nor convert SDR to
	// HDR, and only the explicitly probed CUDA path can feed a 10-bit
	// tone-mapped contract. Tone mappers produce limited-range BT.709.
	p010CUDA := accel == AccelNVENC && s.Features.cudaP010ToneMap && !pictureOf(v).full && (s.Target == nil || (s.Target.pic.prim == "bt709" && s.Target.pic.matrix == "bt709" && !s.Target.pic.full))
	decodeOK := s.canGPUDecode()
	// A cold asynchronous capability result previously disabled decoding for
	// the entire first HDR run, even when the hardware supports Main10. Give
	// this run a small demand-only budget before selecting the GPU graph.
	if s.waitDecode && !decodeOK && pic.tonemap && !s.SoftwareDecode && (accel == AccelVideoToolbox || accel == AccelNVENC || accel == AccelQSV || accel == AccelVAAPI || accel == AccelAMF) {
		if cache, ok := s.Features.decode.(*decodeProbeCache); ok {
			decodeOK = cache.supportsWithin(s.Accel, v, 300*time.Millisecond)
		}
	}

	hardwareDeinterlace := (accel == AccelAMF && s.Accel.AMFDeinterlace != "" && s.gpuDecodeRoute(v) == "d3d11va") ||
		(accel == AccelQSV && s.Accel.QSVDeinterlace)
	gpuOff := (v.Interlaced && !hardwareDeinterlace) || s.PictureCrop != nil || pic.pad || pic.convert != "" || (pic.tonemap && pic.tenBit && !p010CUDA)
	dv5 := pic.tonemap && v.DolbyVision && v.DolbyVisionProfile == 5
	gpuInput, gpuFilters, gpuOK := gpuPipeline(s, accel, pic.w, pic.h, pic.tonemap, pic.tenBit, burn)
	if accel == AccelVAAPI && pic.tonemap && !dv5 && pic.convert == "" && pic.w > 0 && pic.h > 0 {
		method := s.vaapiToneMethod(v, pic)
		if method != "" {
			// Subtitle and geometry filters operate on software frames. Map at
			// source size when those filters still need the original canvas.
			softwareOut := burn || s.PictureCrop != nil || pic.pad
			w, h := pic.w, pic.h
			if softwareOut {
				w, h = v.Width, v.Height
			}
			if w > 0 && h > 0 {
				input, filters, upload := vaapiToneGraph(method, vaapiDevice(s.Accel), w, h, decodeOK && !v.Interlaced, pic.tenBit, softwareOut)
				if v.Interlaced {
					if decodeOK {
						input = append(input, "-hwaccel", "vaapi", "-hwaccel_device", "va")
					}
					filters = append([]string{"yadif=mode=send_frame:parity=auto:deint=all"}, filters...)
				}
				if burn {
					return input, filters, false
				}
				if softwareOut {
					filters = format(size(filters))
					filters[len(filters)-1] = upload
				} else if pic.setSAR != "" {
					filters = append(filters, pic.setSAR)
				}
				return input, filters, true
			}
		}
	}
	if dv5 {
		// The VideoToolbox mapper produced visibly different colours from
		// tonemapx on profile 5. Keep decode/encode hardware where possible,
		// but do the RPU reshape and tone map with the validated CPU graph.
		gpuOK = false
		gpuOff = true
	}

	switch {
	case gpuOK && !gpuOff:
		inputArgs = append(inputArgs, gpuInput...)
		chain = append(chain, gpuFilters...)
		if pic.setSAR != "" {
			chain = append(chain, pic.setSAR)
		}
		if accel == AccelQSV && slices.Contains(gpuFilters, "hwdownload") {
			return inputArgs, chain, false
		}
		hwFrames = true
	case accel == AccelVideoToolbox && decodeOK && pic.tonemap && !dv5 && !gpuOff && !burn && s.Features.hasFilter("scale_vt"):
		// Decode, tone-map and scale on the GPU.
		inputArgs = append(inputArgs, "-hwaccel", "videotoolbox", "-hwaccel_output_format", "videotoolbox_vld")
		chain = append(chain, fmt.Sprintf("scale_vt=w=%d:h=%d:color_matrix=bt709:color_primaries=bt709:color_transfer=bt709", pic.w, pic.h))
		if pic.setSAR != "" {
			chain = append(chain, pic.setSAR)
		}
		hwFrames = true
	case accel == AccelVAAPI && !pic.tonemap && !burn && decodeOK && s.PictureCrop == nil && !pic.pad && pic.convert == "" &&
		pic.w > 0 && pic.h > 0 && !s.Accel.NoGPUScale && s.Features.hasFilter("scale_vaapi") &&
		(!pic.tenBit || s.Accel.VAAPIMain10Scale) && (!v.Interlaced || (s.Accel.VAAPIDeinterlace && v.BitDepth <= 8 && !pic.tenBit)):
		inputArgs = append(inputArgs, "-hwaccel", "vaapi", "-hwaccel_device", vaapiDevice(s.Accel), "-hwaccel_output_format", "vaapi")
		if v.Interlaced {
			chain = append(chain, vaapiDeinterlace)
		}
		pixel := "nv12"
		if pic.tenBit {
			pixel = "p010le"
		}
		chain = append(chain, vaapiScale(pic.w, pic.h, pixel))
		if pic.setSAR != "" {
			chain = append(chain, pic.setSAR)
		}
		hwFrames = true
	case accel == AccelVideoToolbox && decodeOK:
		inputArgs = append(inputArgs, "-hwaccel", "videotoolbox")
	case accel == AccelNVENC && decodeOK:
		inputArgs = append(inputArgs, "-hwaccel", "cuda")
	case accel == AccelQSV && s.Features.hwaccels["qsv"] && decodeOK && !(burn && !pic.tonemap && v.BitDepth > 8):
		// QSV frames from a 10-bit source cannot feed the software subtitles
		// filter (ffmpeg: "Impossible to convert between the formats ...
		// src: qsv"). Decode in software, as the hardware-decode fallback
		// would, so the first run does not fail after the source opens.
		inputArgs = append(inputArgs, qsvSoftwareFilterInput(s.gpuDecodeRoute(v))...)
	case accel == AccelAMF && decodeOK:
		route := s.gpuDecodeRoute(v)
		inputArgs = append(inputArgs, "-hwaccel", route)
	case accel == AccelVAAPI:
		dev := vaapiDevice(s.Accel)
		decodeDevice := dev
		if burn {
			inputArgs = append(inputArgs, "-init_hw_device", "vaapi=va:"+dev, "-filter_hw_device", "va")
			decodeDevice = "va"
		} else {
			inputArgs = append(inputArgs, "-vaapi_device", dev)
		}
		if decodeOK {
			inputArgs = append(inputArgs, "-hwaccel", "vaapi", "-hwaccel_device", decodeDevice)
		}
	}

	if !hwFrames {
		// PMS deinterlaces conversions before scaling. Keep these frames
		// in the software graph until device deinterlacers are probed too;
		// selecting a GPU scaler alone would preserve combed fields.
		if v.Interlaced {
			chain = append(chain, "yadif=mode=send_frame:parity=auto:deint=all")
		}
		preScaled := false
		switch {
		case pic.convert != "":
			chain = append(chain, pic.convert)
		case pic.tonemap:
			if dv5 && s.Features.hasFilter("tonemapx") {
				// Jellyfin's DV-aware mapper consumes 10-bit 4:2:0 and uses
				// the decoder's RPU side data for IPT reshaping.
				chain = append(chain, "format=yuv420p10le", "tonemapx=tonemap=hable:desat=0:t=bt709:m=bt709:p=bt709:format=yuv420p:apply_dovi=1")
			} else if !dv5 && !pic.tenBit && s.Features.hasFilter("tonemapx") {
				// Jellyfin's SIMD 10-bit YUV tone-mapper avoids single-threaded
				// float32 RGB conversion on CPU filter paths (such as Windows QSV
				// HDR->SDR, #408). Scaling 10-bit YUV first cuts pixel work 4x+.
				if !burn && s.PictureCrop == nil && pic.scaling && (v.Width <= 0 || (pic.w <= v.Width && pic.h <= v.Height)) {
					chain = size(chain)
					preScaled = true
				}
				chain = append(chain, "format=yuv420p10le", "tonemapx=tonemap=hable:desat=0:t=bt709:m=bt709:p=bt709:format=yuv420p")
			} else if !dv5 {
				if filt, ok := cpuToneMap(s.Features); ok {
					if v.DolbyVision && v.DolbyVisionProfile == 7 && !burn && s.PictureCrop == nil && pic.scaling && v.Width > 0 && v.Height > 0 &&
						pic.w <= v.Width && pic.h <= v.Height && s.Features.hasFilter("zscale") && s.Features.hasFilter("tonemap") {
						chain = size(chain)
						preScaled = true
					}
					chain = append(chain, filt)
				}
			}
		}
		if !burn {
			if preScaled {
				chain = format(chain)
			} else {
				chain = format(size(chain))
			}
		}
	}
	return inputArgs, chain, hwFrames
}

// planEncodeArgs builds the encoder invocation: rate control, the selected
// encoder's preset/quality options and the output colour tags.
func planEncodeArgs(s runSpec, pic picturePlan, enc, codec string, hwFrames bool) []string {
	// Encoder.
	videoKbps := videoBitrate(s.Info, s.Decision)
	if s.Rate.TargetKbps > 0 {
		videoKbps = s.Rate.TargetKbps
	}
	peakKbps := videoKbps * 3 / 2
	bufferKbits := videoKbps * 2
	if s.Rate.MaxrateKbps > 0 {
		peakKbps = s.Rate.MaxrateKbps
	}
	if s.Rate.BufsizeKbps > 0 {
		bufferKbits = s.Rate.BufsizeKbps
	}
	if codec == "h264" && s.Decision.H264Level > 0 {
		if maxRate, maxBuffer, ok := H264HighLevelLimits(s.Decision.H264Level); ok {
			videoKbps = min(videoKbps, maxRate)
			peakKbps = min(peakKbps, maxRate)
			bufferKbits = min(bufferKbits, maxBuffer)
		}
	}
	b := fmt.Sprintf("%dk", videoKbps)
	maxr := fmt.Sprintf("%dk", peakKbps)
	buf := fmt.Sprintf("%dk", bufferKbits)
	e := []string{"-c:v", enc}
	xPreset := "veryfast"
	if s.FastStart {
		xPreset = "ultrafast"
	}
	switch enc {
	case "libx264":
		preset, bframes, pyramid, _ := x264FramePlan(s)
		xPreset = preset
		e = append(e, "-bf", strconv.Itoa(bframes))
		if s.Decision.H264Level == 0 {
			e = append(e, "-x264-params", "b-pyramid="+pyramid)
		}
		// Preserve fine detail at the bounded software thread budget. The
		// natural-footage baseline validates CRF 18 at the same VBV cap;
		// throughput improvements must not rely on lowering image quality.
		crf := "18"
		threads := strconv.Itoa(softwareThreadBudget(pic.w, pic.h, runtime.GOMAXPROCS(0)))
		if s.Rate.Quality {
			e = append(e, "-preset", xPreset, "-crf", crf, "-maxrate", maxr, "-bufsize", buf, "-profile:v", "high", "-threads", threads)
		} else {
			e = append(e, "-preset", xPreset, "-crf", crf, "-maxrate", b, "-bufsize", buf, "-profile:v", "high", "-threads", threads)
		}
		if s.FastStart {
			e = append(e, "-tune", "zerolatency")
		}
	case "libx265":
		params := "log-level=error"
		if s.AdaptiveHLS {
			params += ":open-gop=0:high-tier=0:bframes=4:b-pyramid=1"
		}
		if pic.outRange == rangeHDR10 || pic.outRange == rangeHLG {
			params += hdrX265Params(pic.outRange)
		}
		peak := b
		if s.Rate.Quality {
			peak = maxr
		}
		e = append(e, "-preset", xPreset, "-crf", "23", "-maxrate", peak, "-bufsize", buf, "-x265-params", params)
	case "h264_videotoolbox", "hevc_videotoolbox":
		// Disable open GOPs so forced keyframes are independent HLS cuts.
		e = append(e, "-flags", "+cgop")
		if s.Rate.Quality {
			e = append(e, "-q:v", "65", "-maxrate", maxr, "-bufsize", buf, "-allow_sw", "0")
		} else {
			e = append(e, "-b:v", b, "-maxrate", maxr, "-bufsize", buf, "-allow_sw", "0")
		}
		if s.FastStart {
			e = append(e, "-realtime", "1")
		}
		if enc == "h264_videotoolbox" {
			e = append(e, "-profile:v", "high")
		} else if pic.tenBit {
			e = append(e, "-profile:v", "main10")
		}
	case "h264_nvenc", "hevc_nvenc":
		preset := "p4"
		if s.FastStart {
			preset = "p1"
		}
		if enc == "h264_nvenc" {
			var bframes int
			preset, bframes, _ = nvencFramePlan(s)
			e = append(e, "-bf", strconv.Itoa(bframes))
		}
		if s.Rate.Quality {
			e = append(e, "-preset", preset, "-rc", "vbr", "-cq", "21", "-maxrate", maxr, "-bufsize", buf, "-forced-idr", "1")
		} else {
			e = append(e, "-preset", preset, "-rc", "vbr", "-b:v", b, "-maxrate", maxr, "-bufsize", buf, "-forced-idr", "1")
		}
		if enc == "h264_nvenc" {
			e = append(e, "-profile:v", "high")
		} else if pic.tenBit {
			e = append(e, "-profile:v", "main10")
		}
	case "h264_qsv", "hevc_qsv", "av1_qsv":
		// HLS cuts require IDR pictures, rather than ordinary forced I frames.
		if enc != "av1_qsv" {
			e = append(e, "-forced_idr", "1")
		}
		e = append(e, qsvRateArgs(qsvMode(s, enc), b, maxr, buf)...)
		if enc == "h264_qsv" {
			e = append(e, "-profile:v", "high")
		} else if enc == "hevc_qsv" && pic.tenBit {
			e = append(e, "-profile:v", "main10")
		}
	case "h264_amf", "hevc_amf", "av1_amf":
		quality := "balanced"
		if s.FastStart {
			quality = "speed"
		}
		e = append(e, "-usage", "transcoding", "-quality", quality, "-rc", "vbr_peak", "-b:v", b, "-maxrate", maxr, "-bufsize", buf)
		if enc == "h264_amf" {
			e = append(e, "-profile:v", "high")
		} else if enc == "hevc_amf" {
			if pic.tenBit {
				e = append(e, "-profile:v", "main10")
			}
			e = append(e, "-header_insertion_mode", "gop", "-gops_per_idr", "1")
		} else {
			e = append(e, "-header_insertion_mode", "gop")
		}
	case "h264_vaapi", "hevc_vaapi":
		rcKey := enc
		if enc == "hevc_vaapi" && pic.tenBit {
			rcKey = vaapiMain10
		}
		// The VAAPI driver requires the target bitrate to fit within maxrate.
		if peakKbps < videoKbps {
			videoKbps, b = peakKbps, maxr
		}
		rcMode := "VBR"
		if s.Rate.Quality {
			rcMode = "QVBR"
			if m := s.Accel.VAAPIQualityRC[rcKey]; m != "" {
				rcMode = m
			}
		} else if m := s.Accel.VAAPIBitrateRC[rcKey]; m != "" {
			rcMode = m
		}
		switch rcMode {
		case "QVBR":
			// FFmpeg VAAPI QVBR still requires a target bitrate (unlike QSV
			// quality modes). Without -b:v, encode fails with "Bitrate must
			// be set for QVBR RC mode" and falls back to CPU.
			e = append(e, "-rc_mode", "QVBR", "-global_quality", "23", "-b:v", b, "-maxrate", maxr, "-bufsize", buf)
		case "CBR":
			e = append(e, "-rc_mode", "CBR", "-b:v", b, "-maxrate", b, "-bufsize", buf)
		case "CQP":
			e = append(e, "-rc_mode", "CQP", "-global_quality", strconv.Itoa(vaapiCQPForBitrate(pic.w, pic.h, videoKbps, codec)))
		default:
			e = append(e, "-rc_mode", "VBR", "-b:v", b, "-maxrate", maxr, "-bufsize", buf)
		}
		if enc == "h264_vaapi" {
			e = append(e, "-profile:v", "high")
		} else if pic.tenBit {
			e = append(e, "-profile:v", "main10")
		}
	}
	if codec == "h264" && s.Decision.H264Level > 0 {
		// Apply only to the negotiated output contract. Legacy Plex decisions
		// leave H264Level zero and retain their byte-identical arguments.
		e = append(e, "-level:v", fmt.Sprintf("%d.%d", s.Decision.H264Level/10, s.Decision.H264Level%10))
		if enc == "h264_nvenc" {
			// NVENC adds references internally; refs=3,bf=2 requires level
			// 6.0 at 4K even when the generic four-picture budget fits 5.1.
			e = append(e, "-refs", "1")
		} else if enc == "libx264" {
			// x264FramePlan already emitted the B-frame limit. A level limits
			// the reference budget; it must not re-enable ramp reordering.
			e = append(e, "-refs", "3")
		} else {
			e = append(e, "-refs", "3", "-bf", "2")
		}
		if s.Decision.H264FrameRate > 0 {
			e = append(e, "-r", strconv.FormatFloat(s.Decision.H264FrameRate, 'f', -1, 64))
		}
		if enc == "libx264" {
			// ultrafast otherwise disables the High-only transform and can emit
			// Constrained Baseline despite -profile:v high.
			_, _, pyramid, _ := x264FramePlan(s)
			e = append(e, "-x264-params", "8x8dct=1:b-pyramid="+pyramid)
		}
	}
	if codec == "hevc" {
		e = append(e, "-tag:v", "hvc1")
	}
	if s.AdaptiveHLS && enc != "libx264" && enc != "libx265" {
		// Hardware presets can choose different reordering between rungs.
		e = append(e, "-bf", "0")
	}
	// Tag the output colours. Not with GPU frames: the hardware filters set
	// them, and output colour options make ffmpeg insert a software
	// conversion that cannot take hardware frames.
	switch {
	case hwFrames:
	case s.Target != nil:
		trc := "bt709"
		switch pic.outRange {
		case rangeHDR10:
			trc = "smpte2084"
		case rangeHLG:
			trc = "arib-std-b67"
		}
		// Range follows the frames: zscale converts it, else the source's
		// already matches (convertsColour).
		e = append(e, "-color_primaries", s.Target.pic.prim, "-color_trc", trc, "-colorspace", s.Target.pic.matrix)
	case pic.outRange == rangeHDR10 || pic.outRange == rangeHLG:
		trc := "smpte2084"
		if pic.outRange == rangeHLG {
			trc = "arib-std-b67"
		}
		e = append(e, "-color_primaries", "bt2020", "-color_trc", trc, "-colorspace", "bt2020nc")
	default:
		e = append(e, "-color_primaries", "bt709", "-color_trc", "bt709", "-colorspace", "bt709")
	}
	return e
}

// planVideo builds decode/filter/encode arguments for a video transcode.
func planVideo(s runSpec, v *core.StreamInfo) videoPlan {
	d := s.Decision
	var p videoPlan
	if v == nil || d.VideoCopy {
		return p
	}
	if s.vaapiToneDecision != nil && s.vaapiToneDecision.Route == "unavailable" {
		p.err = &GraphError{Message: slowVAAPIToneMapMessage(), Code: ReasonEncoderToneMapCapacity}
		return p
	}
	codec := d.VideoCodec
	if codec == "" {
		codec = "h264"
	}
	enc, hw := s.videoEncoder()
	if !hw {
		p.inputArgs = append(p.inputArgs, "-threads", strconv.Itoa(softwareThreadBudget(v.Width, v.Height, runtime.GOMAXPROCS(0))))
	}
	accel := AccelNone
	if hw {
		accel = s.Accel.Name
	}
	pic := planPicture(s, v, codec)
	if pic.blocked != "" {
		p.err = &GraphError{Message: pic.blocked}
		return p
	}
	sub := findStream(s.Info, d.SubtitleStream, "subtitle")
	burn := d.BurnSubtitles && sub != nil && (!sub.External || s.hasStagedSubtitle(sub))

	// Software pixel format the encoder receives.
	swFmt := "yuv420p"
	if pic.tenBit {
		swFmt = "yuv420p10le"
		if hw {
			swFmt = "p010le"
		}
	} else if accel == AccelQSV || accel == AccelVAAPI {
		swFmt = "nv12"
	}
	// size crops and scales software frames to the encoded picture; finish
	// sizes, pads and formats them for the encoder.
	size := func(c []string) []string {
		if crop := s.PictureCrop; crop != nil {
			c = append(c, fmt.Sprintf("crop=%d:%d:%d:%d", crop.width, crop.height, crop.x, crop.y))
		}
		if pic.scaling {
			c = append(c, fmt.Sprintf("scale=%d:%d", pic.w, pic.h))
		}
		return c
	}
	vaapiUpload := "hwupload"
	format := func(c []string) []string {
		if pic.pad {
			c = append(c, fmt.Sprintf("pad=%d:%d:(ow-iw)/2:(oh-ih)/2", s.Target.width, s.Target.height))
		}
		if pic.setSAR != "" {
			c = append(c, pic.setSAR)
		}
		c = append(c, "format="+swFmt)
		if accel == AccelVAAPI {
			c = append(c, vaapiUpload)
		}
		return c
	}
	finish := func(c []string) []string { return format(size(c)) }

	in := "[" + inputStream(s, v) + "]"
	chainInput, chain, hwFrames := planFilterChain(s, v, pic, accel, burn, size, format)
	if accel == AccelVAAPI && slices.Contains(chainInput, "vk") {
		vaapiUpload = "hwupload=derive_device=vaapi"
	}
	p.hwFrames = hwFrames
	bitmapHW := false
	bitmapOverlay, bitmapUpload := "", ""
	if burn && IsImageSubtitle(sub.Codec) && !sub.External {
		if input, filters, overlay, upload, ok := bitmapPipeline(s, v, pic, accel, swFmt); ok {
			chainInput, chain = input, filters
			bitmapOverlay, bitmapUpload, bitmapHW = overlay, upload, true
			// The final overlay may use software frames. Only a hardware
			// overlay (or the VAAPI re-upload) feeds hardware to the encoder.
			hwFrames = upload != "" || accel == AccelVAAPI
			p.hwFrames = hwFrames
		}
	}
	// For bitmap burns, scale on VAAPI before downloading for the software
	// overlay. Upload the result back to the same device for encoding.
	vaapiBitmap := !bitmapHW && burn && IsImageSubtitle(sub.Codec) && !sub.External && accel == AccelVAAPI &&
		slices.Contains(chainInput, "-hwaccel") && !v.Interlaced && !s.Accel.NoGPUScale && s.Features.hasFilter("scale_vaapi") &&
		pic.w > 0 && pic.h > 0 && s.PictureCrop == nil && !pic.pad && pic.convert == "" && !pic.tonemap && !pic.tenBit && pic.setSAR == ""
	if vaapiBitmap {
		chainInput = append(chainInput, "-hwaccel_output_format", "vaapi")
		p.hwFrames = true
		chain = []string{vaapiScale(pic.w, pic.h, "nv12"), "hwdownload", "format=nv12"}
	}
	if pic.tonemap && !toneMapped(chain, hwFrames) {
		p.err = &GraphError{Message: toneMapUnavailableMessage()}
		return p
	}
	_, encodedPreroll := hlsAudioPreroll(s)
	_, copiedPreroll := hlsCopiedAudioPreroll(s)
	if encodedPreroll || copiedPreroll || hlsNVENCPreroll(s) > 0 {
		chain = append([]string{"trim=start=" + secs(s.Start)}, chain...)
	} else if mpegtsSeekLead(s) > 0 {
		chain = append([]string{"trim=start=" + strconv.FormatFloat(s.Start.Seconds(), 'f', 9, 64)}, chain...)
	}
	p.inputArgs = append(p.inputArgs, chainInput...)

	var graph string
	switch {
	case burn && IsImageSubtitle(sub.Codec) && !sub.External:
		post := finish(nil)
		subW, subH := v.Width, v.Height
		if bitmapHW {
			post = nil
			subW, subH = pic.w, pic.h
		} else if vaapiBitmap {
			post = format(nil)
			subW, subH = pic.w, pic.h
		} else if pic.scaling || s.PictureCrop != nil {
			// Overlay at the output size: scale the picture first and
			// draw the subtitle onto the smaller frame, instead of
			// overlaying every source-size frame and scaling after
			// (#313). Crop the subtitle canvas with the same coordinates
			// before scaling so placement remains aligned with the picture.
			chain = size(chain)
			post = format(nil)
			subW, subH = pic.w, pic.h
		}
		pre := strings.Join(chain, ",")
		if pre == "" {
			pre = "null"
		}
		subScale := "null"
		if subW > 0 && subH > 0 {
			subScale = fmt.Sprintf("scale=%d:%d", subW, subH)
		}
		if crop := s.PictureCrop; crop != nil {
			// Subtitle canvases can differ from the coded picture (for
			// example 1920x1080 PGS on 1920x800 video). Express the
			// picture crop in canvas coordinates without first upscaling
			// the subtitle to a source-sized intermediate.
			subScale = fmt.Sprintf("crop=iw*%d/%d:ih*%d/%d:iw*%d/%d:ih*%d/%d:exact=1,", crop.width, v.Width, crop.height, v.Height, crop.x, v.Width, crop.y, v.Height) + subScale
		}
		// Without -copyts, -ss puts this run's frames at PTS 0 while a
		// bitmap subtitle packet can keep its title timestamp. Reset both
		// before overlay so the filter does not hold the picture waiting
		// for a clock that never meets, and so the segment muxer's
		// output_ts_offset is what places the run on the title timeline.
		// A -copyts run already has both on the title clock, which its
		// audio keeps too.
		if s.Start > 0 && !s.titleClock() {
			pre += ",setpts=PTS-STARTPTS"
			if subScale == "null" {
				subScale = "setpts=PTS-STARTPTS"
			} else {
				subScale = "setpts=PTS-STARTPTS," + subScale
			}
		}
		overlay := "overlay=eof_action=pass," + strings.Join(post, ",")
		if bitmapHW {
			overlay = bitmapOverlay
			subScale += bitmapUpload
		}
		graph = fmt.Sprintf("%s%s[base];[0:%d]%s[sub];[base][sub]%s[vout]",
			in, pre, sub.Index, subScale, overlay)
	case burn && s.Features.hasFilter("subtitles"):
		src := s.Input
		opt := ""
		if sub.External && sub.ExternalURL != "" {
			src = sub.ExternalURL
		} else {
			opt = fmt.Sprintf(":si=%d", subtitleOrdinal(s.Info, sub.Index))
		}
		// The subtitles filter looks up cues by frame PTS. Without -copyts,
		// input -ss resets that to 0, so a seeked run would burn the opening
		// cues (or stall if the filter then emits the file's own timeline).
		// Shift onto the title clock for the lookup, then back to the
		// run-relative clock the muxer offsets. The filter's own offset
		// option saturates at ten minutes, which is shorter than a resume.
		// A -copyts run's frames are on the title clock already: shifting
		// them burned the cues one offset later and moved the picture off
		// its audio (#191).
		shift := s.Start > 0 && !s.titleClock()
		if shift {
			chain = append(chain, "setpts=PTS+"+secs(s.Start)+"/TB")
		}
		chain = append(chain, fmt.Sprintf("subtitles=filename=%s%s", escapeFilterValue(src), opt))
		if shift {
			chain = append(chain, "setpts=PTS-STARTPTS")
		}
		chain = finish(chain)
		graph = in + strings.Join(chain, ",") + "[vout]"
	default:
		if burn {
			// Text burn-in needs libass (the subtitles filter); without it
			// the client gets the subtitle as a sidecar instead.
			if !hwFrames {
				chain = finish(chain)
			}
		}
		if len(chain) == 0 {
			chain = []string{"null"}
		}
		graph = in + strings.Join(chain, ",") + "[vout]"
	}
	p.graph = graph

	// VAAPI's software-filter paths end in hwupload too. Output colour
	// options after that upload cause FFmpeg to insert an impossible software
	// conversion between VAAPI surfaces and the encoder.
	p.encodeArgs = planEncodeArgs(s, pic, enc, codec, hwFrames || accel == AccelVAAPI)
	return p
}

// toneMapped reports whether the filter chain actually converts HDR to SDR.
// Hardware frames are a tone map only when the GPU branch that set them
// was selected for a tone-map (scale_vt, tonemap_vaapi, tonemap_cuda).
func toneMapped(chain []string, hwFrames bool) bool {
	if hwFrames {
		return true
	}
	g := strings.Join(chain, ",")
	return strings.Contains(g, "tonemap") || strings.Contains(g, "libplacebo") || strings.Contains(g, "zscale")
}

func filterGraph(args []string) string {
	for i := 0; i < len(args)-1; i++ {
		if args[i] == "-filter_complex" {
			return args[i+1]
		}
	}
	return ""
}

func hdrX265Params(outRange string) string {
	trc := "smpte2084"
	if outRange == rangeHLG {
		trc = "arib-std-b67"
	}
	return ":hdr10-opt=1:repeat-headers=1:colorprim=bt2020:colormatrix=bt2020nc:transfer=" + trc
}

// videoBitrate is the video share of a transcode decision's bitrate.
func videoBitrate(info core.MediaInfo, d core.Decision) int {
	k := d.BitrateKbps - decisionAudioKbps(info, d)
	if d.BitrateKbps <= 0 {
		k = bitrateCeiling(d.MaxHeight, d.VideoCodec)
	}
	if k < 200 {
		k = 200
	}
	return k
}

// subtitleArgs extracts one embedded text subtitle stream as WebVTT on
// stdout.
func subtitleArgs(input string, streamIndex int) []string {
	args := []string{"-hide_banner", "-nostdin", "-loglevel", "error"}
	input = backgroundReadURL(input)
	args = append(args, inputSafetyArgs(input, false)...)
	args = append(args, httpInputArgs(input, true)...)
	return append(args, "-i", input, "-map", fmt.Sprintf("0:%d", streamIndex), "-c:s", "webvtt", "-f", "webvtt", "pipe:1")
}

// subtitleStreamArgs streams one embedded text subtitle stream from from
// in format ("ass", "srt", or "vtt") on stdout: input seek with -copyts keeps
// the cue times on the title clock, and every event is written as soon as it
// is read. throttle reads the first minute at full speed and then 1.5x real time.
func subtitleStreamArgs(input string, streamIndex int, format string, from time.Duration, throttle bool) []string {
	args := []string{"-hide_banner", "-nostdin", "-loglevel", "error"}
	input = backgroundReadURL(input)
	args = append(args, inputSafetyArgs(input, false)...)
	args = append(args, httpInputArgs(input, true)...)
	if throttle {
		args = append(args, "-readrate", "1.5", "-readrate_initial_burst", "60")
	}
	if from > 0 {
		args = append(args, "-ss", secs(from))
	}
	args = append(args, "-copyts", "-i", input, "-map", fmt.Sprintf("0:%d", streamIndex))
	switch strings.ToLower(strings.TrimPrefix(format, ".")) {
	case "srt", "subrip":
		return append(args, "-c:s", "srt", "-f", "srt", "-flush_packets", "1", "pipe:1")
	case "vtt", "webvtt":
		return append(args, "-c:s", "webvtt", "-f", "webvtt", "-flush_packets", "1", "pipe:1")
	default:
		return append(args, "-c:s", "ass", "-f", "ass", "-ignore_readorder", "1", "-flush_packets", "1", "pipe:1")
	}
}

// vaapiCQPForBitrate derives a constant-quantizer value (18..36) when a VAAPI
// driver only supports CQP (for example low-power EncSliceLP without EU rate-
// control shaders), scaling QP to roughly match the requested bitrate budget
// for the output resolution.
func vaapiCQPForBitrate(w, h, kbps int, codec string) int {
	if kbps <= 0 {
		return 23
	}
	pixels := w * h
	if pixels <= 0 {
		pixels = 1920 * 1080
	}
	// Reference bitrate for QP 23 at 1080p: ~8000 kbps for H.264, ~5000 kbps for HEVC.
	ref1080 := 8000.0
	if codec == "hevc" {
		ref1080 = 5000.0
	}
	refKbps := ref1080 * (float64(pixels) / float64(1920*1080))
	if refKbps < 600 {
		refKbps = 600
	}
	// Every ~6 QP steps halves/doubles bitrate: deltaQP ≈ 6 * log2(refKbps / kbps).
	qp := int(math.Round(23.0 + 6.0*math.Log2(refKbps/float64(kbps))))
	if qp < 18 {
		qp = 18
	}
	if qp > 36 {
		qp = 36
	}
	return qp
}
