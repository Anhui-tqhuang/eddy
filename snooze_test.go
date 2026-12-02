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

// A job that asks for a short Retry again and again does not keep its
// worker: past a second waited out in it, it is snoozed, and another job
// gets the worker.
func TestRetry_a_job_retrying_for_ever_does_not_keep_its_worker(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	busy := eddy.NewTask[note]("busy")
	other := eddy.NewTask[note]("other")
	var done seenLog[int]
	run(t, db, eddy.WithWorkers(1),
		eddy.Perform(busy, func(context.Context, note) error { return eddy.Retry(10 * time.Millisecond) }),
		eddy.Perform(other, func(context.Context, note) error { done.add(1); return nil }),
	)
	if err := busy.Enqueue(ctx, db, note{N: 1}); err != nil {
		t.Fatal(err)
	}
	<-time.After(200 * time.Millisecond) // the busy one has the only worker
	start := time.Now()
	if err := other.Enqueue(ctx, db, note{N: 2}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool { return done.n() == 1 })
	if took := time.Since(start); took > 10*time.Second {
		t.Errorf("the other job waited %v for the worker, want it freed within a few seconds", took)
	}
}

// Retry(0), "again now", does not spin the worker: each pass costs at least
// a few tens of milliseconds of the second a job may wait in its worker, so
// it runs a bounded number of times before it is handed back.
func TestRetry_zero_does_not_spin_the_worker(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	spin := eddy.NewTask[note]("spin")
	var got seenLog[int]
	run(t, db, eddy.Perform(spin, func(context.Context, note) error {
		got.add(1)
		return eddy.Retry(0)
	}))
	if err := spin.Enqueue(ctx, db, note{N: 1}); err != nil {
		t.Fatal(err)
	}
	<-time.After(3 * time.Second)
	if n := got.n(); n > 200 {
		t.Errorf("Retry(0) ran %d times in 3 seconds, want a bounded few", n)
	}
	if got.n() == 0 {
		t.Error("the task never ran")
	}
}
