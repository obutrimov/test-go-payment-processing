package backoff

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestGrowDoublesUntilMax(t *testing.T) {
	b := New()
	want := []time.Duration{1, 2, 4, 8, 16, 30, 30, 30}
	for i, w := range want {
		if b.current != w*time.Second {
			t.Fatalf("шаг %d: пауза = %v, ожидаю %v", i, b.current, w*time.Second)
		}
		b.Grow()
	}
	if b.current != Max {
		t.Fatalf("после многократного Grow пауза = %v, ожидаю Max %v", b.current, Max)
	}
}

func TestResetReturnsToMin(t *testing.T) {
	b := New()
	for i := 0; i < 5; i++ {
		b.Grow()
	}
	b.Reset()
	if b.current != Min {
		t.Fatalf("после Reset пауза = %v, ожидаю Min %v", b.current, Min)
	}
}

func TestWaitRespectsCancelledCtx(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	b := New()
	if err := b.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("ожидаю context.Canceled, получила %v", err)
	}
}

func TestWaitReturnsAfterCurrentDuration(t *testing.T) {
	b := New()
	b.current = 50 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()
	if err := b.Wait(ctx); err != nil {
		t.Fatalf("Wait вернул ошибку: %v", err)
	}
	elapsed := time.Since(start)
	if elapsed < 40*time.Millisecond {
		t.Fatalf("Wait вернулась слишком рано: %v", elapsed)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("Wait вернулась слишком поздно: %v", elapsed)
	}
}

func TestWaitInterruptedByCancel(t *testing.T) {
	b := New()
	b.current = 10 * time.Second
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()
	start := time.Now()
	if err := b.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("ожидаю context.Canceled, получила %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("Wait не прервана отменой ctx: %v", elapsed)
	}
}
