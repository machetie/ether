package wasm

import (
	"context"
	"testing"
	"time"
)

func TestWaitBackgroundNoBusyWaitDoesNotHang(t *testing.T) {
	busy := func() bool { return true }
	// Without the marker the call sits until its deadline (the lost prewarm).
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if err := WaitBackground(ctx, busy); err == nil {
		t.Fatal("unmarked call returned before its deadline while busy")
	}
	ctx2, cancel2 := context.WithTimeout(WithNoBusyWait(context.Background()), 5*time.Second)
	defer cancel2()
	start := time.Now()
	if err := WaitBackground(ctx2, busy); err != nil || time.Since(start) > time.Second {
		t.Fatalf("marked call waited: err=%v after %s", err, time.Since(start))
	}
}
