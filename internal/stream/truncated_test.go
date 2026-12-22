package stream

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/braedonsaunders/ether/internal/archive/archivetest"
	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/nzb"
	"github.com/braedonsaunders/ether/internal/vault"
)

// declaredMKV is a Matroska file of n bytes whose Segment header says the
// file has declared bytes. Zero declares an unknown size.
func declaredMKV(seed uint64, n int, declared uint64) []byte {
	b := randBytes(seed, n)
	head := append([]byte{0x1a, 0x45, 0xdf, 0xa3, 0x8b, 0x42, 0x82, 0x88}, "matroska"...)
	head = append(head, 0x18, 0x53, 0x80, 0x67)
	size := uint64(1)<<56 - 1
	if declared > 0 {
		size = declared - uint64(len(head)) - 8
	}
	head = binary.BigEndian.AppendUint64(head, size|1<<56)
	copy(b, head)
	return b
}

func storedZIP(t *testing.T, name string, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	w, err := zw.CreateHeader(&zip.FileHeader{Name: name, Method: zip.Store})
	if err == nil {
		_, err = w.Write(data)
	}
	if err == nil {
		err = zw.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestTruncatedMatroskaIsRejected(t *testing.T) {
	const size = 640_000
	posts := map[string]func(*testing.T, *fakeFetcher, []byte) []byte{
		"plain": func(t *testing.T, f *fakeFetcher, v []byte) []byte {
			return post(t, f, 60_000, postFile{name: "Movie.2024.mkv", data: v})
		},
		"split": func(t *testing.T, f *fakeFetcher, v []byte) []byte {
			return postVolumes(t, f, 60_000, cut(v, 150_000), func(i int) string { return fmt.Sprintf("Movie.2024.mkv.%03d", i+1) })
		},
		"7z": func(t *testing.T, f *fakeFetcher, v []byte) []byte {
			arc := archivetest.Build7zCopy([]archivetest.SevenZipFile{{Name: "Movie.2024.mkv", Data: v}}, false)
			return postVolumes(t, f, 60_000, cut(arc, 150_000), func(i int) string { return fmt.Sprintf("Movie.2024.7z.%03d", i+1) })
		},
		"rar": func(t *testing.T, f *fakeFetcher, v []byte) []byte {
			vols := buildRAR(t, []archivetest.RARFile{{Name: "Movie.2024.mkv", Data: v}}, archivetest.RAROptions{Version: 5, VolumeSize: 150_000})
			return postVolumes(t, f, 60_000, vols, newStyle("Movie.2024"))
		},
		"zip": func(t *testing.T, f *fakeFetcher, v []byte) []byte {
			return postVolumes(t, f, 60_000, [][]byte{storedZIP(t, "Movie.2024.mkv", v)}, func(int) string { return "Movie.2024.zip" })
		},
	}
	for kind, build := range posts {
		for _, tc := range []struct {
			name     string
			declared uint64
			reject   bool
		}{
			{"whole", size, false},
			{"trailing bytes", size - 5000, false},
			{"unknown size", 0, false},
			{"half a percent missing", size * 1000 / 995, false},
			{"one percent missing", size*100/99 + 1, true},
			{"36 percent missing", 1_000_000, true},
			{"absurd size", 1 << 55, true},
		} {
			t.Run(kind+"/"+tc.name, func(t *testing.T) {
				f := newFakeFetcher()
				video := declaredMKV(9, size, tc.declared)
				doc := build(t, f, video)
				e := newTestEngine(t, f, nil, Options{})
				if !tc.reject {
					src := openSource(t, e, "whole", doc)
					if got := readAll(t, src, 32<<10); !bytes.Equal(got, video) {
						t.Fatal("wrong bytes")
					}
					return
				}
				if _, err := e.Open(t.Context(), "cut", doc); !errors.Is(err, ErrTruncatedVideo) || !errors.Is(err, core.ErrReleaseRejected) {
					t.Fatalf("Open = %v; want ErrTruncatedVideo + ErrReleaseRejected", err)
				}
				fresh := newTestEngine(t, f, nil, Options{})
				if ok, err := fresh.CheckRelease(t.Context(), "cut", doc); ok || !errors.Is(err, ErrTruncatedVideo) || !errors.Is(err, core.ErrReleaseRejected) {
					t.Fatalf("CheckRelease = %v, %v; want ErrTruncatedVideo + ErrReleaseRejected", ok, err)
				}
			})
		}
	}
}

// The check reads bytes planning already fetched.
func TestTruncatedCheckFetchesNothingExtra(t *testing.T) {
	calls := func(video []byte) int {
		f := newFakeFetcher()
		arc := archivetest.Build7zCopy([]archivetest.SevenZipFile{{Name: "Movie.2024.mkv", Data: video}}, false)
		doc := postVolumes(t, f, 60_000, cut(arc, 300_000), func(i int) string { return fmt.Sprintf("Movie.2024.7z.%03d", i+1) })
		if _, err := newTestEngine(t, f, nil, Options{}).Open(t.Context(), "cut", doc); !errors.Is(err, ErrTruncatedVideo) {
			t.Fatalf("Open = %v", err)
		}
		return int(f.totalCalls())
	}
	// Planning a 7z set needs its first and last article, and a middle volume's
	// size is assumed.
	if n := calls(declaredMKV(3, 2_000_000, 3_000_000)); n > 4 {
		t.Fatalf("fetched %d articles", n)
	}
}

// A head that cannot be fetched says nothing about the video's length.
func TestTruncatedCheckIgnoresUnreadableHead(t *testing.T) {
	f := newFakeFetcher()
	// The video starts in the third article, which planning does not need.
	arc := archivetest.Build7zCopy([]archivetest.SevenZipFile{
		{Name: "Movie.2024.nfo", Data: randBytes(4, 130_000)},
		{Name: "Movie.2024.mkv", Data: declaredMKV(5, 640_000, 1_000_000)},
	}, false)
	name := func(i int) string { return fmt.Sprintf("Movie.2024.7z.%03d", i+1) }
	doc := postVolumes(t, f, 60_000, cut(arc, 300_000), name)
	if _, err := newTestEngine(t, f, nil, Options{}).Open(t.Context(), "cut", doc); !errors.Is(err, ErrTruncatedVideo) {
		t.Fatalf("readable head: Open = %v; want ErrTruncatedVideo", err)
	}
	f.setMissing(postID(name(0), 3))
	src, err := newTestEngine(t, f, nil, Options{}).Open(t.Context(), "cut", doc)
	if err != nil {
		t.Fatalf("missing head article: Open = %v; want no rejection", err)
	}
	src.Close()
}

// A layout learned by an older version must not bypass the check.
func TestTruncatedSavedLayoutIsRejected(t *testing.T) {
	const size = 640_000
	posts := map[string]func(*fakeFetcher, []byte) []byte{
		"plain": func(f *fakeFetcher, v []byte) []byte {
			return post(t, f, 60_000, postFile{name: "Movie.2024.mkv", data: v})
		},
		"split": func(f *fakeFetcher, v []byte) []byte {
			return postVolumes(t, f, 60_000, cut(v, 150_000), func(i int) string { return fmt.Sprintf("Movie.2024.mkv.%03d", i+1) })
		},
	}
	for kind, build := range posts {
		t.Run(kind, func(t *testing.T) {
			open := func(video []byte, l *vault.Layout) (core.MediaSource, error) {
				f := newFakeFetcher()
				doc, err := nzb.Parse(build(f, video))
				if err != nil {
					t.Fatal(err)
				}
				return newTestEngine(t, f, nil, Options{}).OpenRecord(t.Context(), "movie", &vault.Record{NZB: doc, Layout: l})
			}
			f, learned := newFakeFetcher(), make(chan vault.Layout, 1)
			whole := declaredMKV(7, size, size)
			src := openSource(t, newTestEngine(t, f, nil, Options{OnLayout: func(_ string, l vault.Layout) { learned <- l }}), "movie", build(f, whole))
			readAll(t, src, 32<<10)
			l := <-learned
			src, err := open(whole, &l)
			if err != nil || !src.(*source).plan.restored {
				t.Fatalf("whole file: restored layout not used (err %v)", err)
			}
			src.Close()

			// The same layout, for a file whose header declares more than it has.
			short := declaredMKV(7, size, 900_000)
			l.FirstArticles[0] = bytes.Clone(short[:len(l.FirstArticles[0])])
			for i := range l.Members {
				if l.Members[i].PrefixHash != "" {
					l.Members[i].PrefixHash = fmt.Sprintf("%x", sha256.Sum256(short[:256]))
				}
			}
			if _, err := open(short, &l); !errors.Is(err, ErrTruncatedVideo) {
				t.Fatalf("OpenRecord = %v; want ErrTruncatedVideo", err)
			}
		})
	}
}
