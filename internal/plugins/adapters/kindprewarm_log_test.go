package adapters

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/braedonsaunders/ether/internal/plugins"
)

type lockedBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func TestKindPrewarmLogsGatesAndCall(t *testing.T) {
	var buf lockedBuf
	calls := &prewarmCalls{release: make(chan struct{}), seen: make(chan struct{}, 4)}
	close(calls.release)
	c := &KindCatalog{}
	c.prewarm.log = slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	c.prewarm.call = calls.call
	now := time.Unix(1_700_000_000, 0)
	c.prewarm.now = func() time.Time { return now }
	rec, lib, album, tracks := prewarmFixture(&plugins.KindPrewarmDecl{Route: "/ether/job/resolve-album"})

	c.maybePrewarm(context.Background(), rec, lib, album, tracks)
	<-calls.seen
	time.Sleep(30 * time.Millisecond)
	c.maybePrewarm(context.Background(), rec, lib, album, tracks) // within 10 minutes
	c.maybePrewarm(context.Background(), rec, lib, album, nil)    // no children

	out := buf.String()
	for _, want := range []string{
		"kind prewarm call sent", "album=album-1", "plugin=ether.music", "component=kindprewarm",
		"kind prewarm call done", "warmed within 10 minutes", "no children listed",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("log missing %q:\n%s", want, out)
		}
	}
	if calls.count() != 1 {
		t.Fatalf("calls = %d, want 1", calls.count())
	}
}
