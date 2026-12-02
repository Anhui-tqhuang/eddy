package eddy_test

import (
	"context"
	"testing"
	"time"

	"github.com/Anhui-tqhuang/eddy"
)

// A short Retry is not held to River's scheduler, which makes a snoozed job
// runnable only every few seconds: five Retry(10ms) of one object take well
// under a second, not five times the scheduler's interval.
func TestRetry_short_waits_are_not_held_to_rivers_scheduler(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	kind := eddy.NewKind[string]("short")
	var got seenLog[time.Time]
	run(t, db, eddy.Handle(kind, func(context.Context, string) error {
		got.add(time.Now())
		if got.n() < 6 {
			return eddy.Retry(10 * time.Millisecond)
		}
		return nil
	}))
	start := time.Now()
	if err := db.Enqueue(ctx, kind.Of("one")); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool { return got.n() >= 6 })
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("five retries of 10 ms took %v, want well under 2 s", took)
	}
}

func TestTask_short_retries_are_not_held_to_rivers_scheduler(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	short := eddy.NewTask[note]("short")
	var got seenLog[int]
	run(t, db, eddy.Perform(short, func(context.Context, note) error {
		got.add(1)
		if got.n() < 6 {
			return eddy.Retry(10 * time.Millisecond)
		}
		return nil
	}))
	start := time.Now()
	if err := short.Enqueue(ctx, db, note{N: 1}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool { return got.n() >= 6 })
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("five retries of 10 ms took %v, want well under 2 s", took)
	}
}
