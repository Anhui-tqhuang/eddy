package eddy_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/Anhui-tqhuang/eddy"
)

// note is a task's payload in these tests.
type note struct {
	N    int    `json:"n"`
	Text string `json:"text"`
}

var notes = eddy.NewTask[note]("note")

func TestTask_enqueueInTx_performedOnlyWhenCommitted(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	var got seenLog[note]
	run(t, db, eddy.Perform(notes, func(_ context.Context, n note) error {
		got.add(n)
		return nil
	}))

	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := notes.Enqueue(ctx, tx, note{N: 1, Text: "rolled back"}); err != nil {
		t.Fatal(err)
	}
	_ = tx.Rollback(ctx)
	err = db.InTx(ctx, func(tx *eddy.Tx) error { return notes.Enqueue(ctx, tx, note{N: 2, Text: "committed"}) })
	if err != nil {
		t.Fatal(err)
	}
	if err := notes.Enqueue(ctx, db, note{N: 3, Text: "by itself"}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool {
		return count(&got, note{N: 2, Text: "committed"}) == 1 && count(&got, note{N: 3, Text: "by itself"}) == 1
	})
	if n := count(&got, note{N: 1, Text: "rolled back"}); n != 0 {
		t.Fatalf("a task enqueued in a transaction rolled back was performed %d times", n)
	}
}

func TestTask_theSamePayloadTwice_isPerformedTwice(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	var got seenLog[note]
	same := note{N: 7, Text: "same"}
	for range 2 {
		if err := notes.Enqueue(ctx, db, same); err != nil {
			t.Fatal(err)
		}
	}
	run(t, db, eddy.Perform(notes, func(_ context.Context, n note) error {
		got.add(n)
		return nil
	}))
	waitUntil(t, func() bool { return count(&got, same) == 2 })
}

func TestTask_permanentError_isNotTriedAgain(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	var got seenLog[note]
	run(t, db, eddy.Perform(notes, func(_ context.Context, n note) error {
		got.add(n)
		return eddy.Permanent(errors.New("refused"))
	}))
	if err := notes.Enqueue(ctx, db, note{N: 1}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool { return jobCount(t, db, "kind = 'eddy.task' AND state = 'cancelled'") == 1 })
	if n := got.n(); n != 1 {
		t.Fatalf("performed %d times, want 1", n)
	}
}

func TestTask_retry_waitsWithoutUsingAnAttempt(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	var got seenLog[int]
	run(t, db, eddy.Perform(notes, func(ctx context.Context, _ note) error {
		got.add(eddy.Attempt(ctx))
		if got.n() < 3 {
			return eddy.Retry(10 * time.Millisecond)
		}
		return nil
	}))
	if err := notes.Enqueue(ctx, db, note{N: 1}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool { return jobCount(t, db, "kind = 'eddy.task' AND state = 'completed'") == 1 })
	if n := jobCount(t, db, "kind = 'eddy.task' AND coalesce(array_length(errors, 1), 0) > 0"); n != 0 {
		t.Fatalf("%d tasks have failed attempts, want none: Retry is not a failure", n)
	}
}

func TestTask_error_isTriedAgainUntilItsAttemptsAreUsed(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	twice := eddy.NewTask[note]("twice", eddy.Attempts(2), eddy.Backoff(10*time.Millisecond, 10*time.Millisecond))
	var got seenLog[int]
	run(t, db, eddy.Perform(twice, func(ctx context.Context, _ note) error {
		got.add(eddy.Attempt(ctx))
		return errors.New("not now")
	}))
	if err := twice.Enqueue(ctx, db, note{N: 1}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool { return jobCount(t, db, "kind = 'eddy.task' AND state = 'discarded'") == 1 })
	if all := got.all(); len(all) != 2 || all[0] != 1 || all[1] != 2 {
		t.Fatalf("attempts = %v, want [1 2]", all)
	}
}

func TestTask_backoff_doublesFromFirstUpToLongest(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	slow := eddy.NewTask[note]("slow", eddy.Backoff(time.Hour, 3*time.Hour))
	run(t, db, eddy.Perform(slow, func(context.Context, note) error { return errors.New("not now") }))
	if err := slow.Enqueue(ctx, db, note{N: 1}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool { return jobCount(t, db, "kind = 'eddy.task' AND state = 'retryable'") == 1 })
	var wait time.Duration
	if err := db.QueryRow(ctx, `SELECT extract(epoch FROM scheduled_at - attempted_at) * 1e9
		FROM river_job WHERE kind = 'eddy.task'`).Scan(&wait); err != nil {
		t.Fatal(err)
	}
	if wait < 59*time.Minute || wait > 61*time.Minute {
		t.Fatalf("the first retry waits %v, want an hour", wait)
	}
	tests := []struct {
		attempt int
		want    time.Duration
	}{{1, time.Hour}, {2, 2 * time.Hour}, {3, 3 * time.Hour}, {50, 3 * time.Hour}}
	for _, tt := range tests {
		if got := eddy.BackoffAfter(time.Hour, 3*time.Hour, tt.attempt); got != tt.want {
			t.Errorf("after attempt %d, wait %v, want %v", tt.attempt, got, tt.want)
		}
	}
}

func TestTask_maxWorkers_getsAQueueOfItsOwn(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	own := eddy.NewTask[note]("Own Task", eddy.MaxWorkers(2), eddy.Priority(3))
	if err := own.Enqueue(ctx, db, note{N: 1}); err != nil {
		t.Fatal(err)
	}
	if n := jobCount(t, db, "kind = 'eddy.task' AND queue = 'eddy-task-own_task' AND priority = 3"); n != 1 {
		t.Fatalf("%d tasks in the queue eddy-task-own_task at priority 3, want 1", n)
	}
	var got seenLog[note]
	run(t, db, eddy.Perform(own, func(_ context.Context, n note) error {
		got.add(n)
		return nil
	}))
	waitUntil(t, func() bool { return got.n() == 1 })
}

func TestTask_runWithOnlyTasks_isAllowed(t *testing.T) {
	db := testDB(t)
	var got seenLog[note]
	run(t, db, eddy.Perform(notes, func(_ context.Context, n note) error {
		got.add(n)
		return nil
	}))
	if err := notes.Enqueue(context.Background(), db, note{N: 1}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool { return got.n() == 1 })
}

func TestTask_unknownTask_waitsForAWorker(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	other := eddy.NewTask[note]("other")
	var got seenLog[note]
	run(t, db, eddy.Perform(notes, func(_ context.Context, n note) error {
		got.add(n)
		return nil
	}))
	if err := other.Enqueue(ctx, db, note{N: 1}); err != nil {
		t.Fatal(err)
	}
	if err := notes.Enqueue(ctx, db, note{N: 2}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool { return got.n() == 1 })
	waitUntil(t, func() bool { return jobCount(t, db, "kind = 'eddy.task' AND state = 'retryable'") == 1 })
	if n := jobCount(t, db, "kind = 'eddy.task' AND state IN ('cancelled', 'discarded')"); n != 0 {
		t.Fatalf("%d tasks with no worker were dropped, want none", n)
	}
}

func TestTask_embedded_isPerformedByYourOwnClient(t *testing.T) {
	ctx := context.Background()
	pool := testDB(t).Pool()
	var got seenLog[note]
	ed, err := eddy.Embed(pool, quiet, eddy.Perform(notes, func(_ context.Context, n note) error {
		got.add(n)
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	db := ed.DB(startRiver(t, pool, ed))
	if err := notes.Enqueue(ctx, db, note{N: 1}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool { return got.n() == 1 })
}

func TestTask_declarations_thatCannotWork(t *testing.T) {
	panics := []struct {
		name string
		f    func()
	}{
		{"an empty name", func() { eddy.NewTask[note]("") }},
		{"no attempts", func() { eddy.Attempts(0) }},
		{"a backoff that does not wait", func() { eddy.Backoff(0, time.Second) }},
		{"a backoff whose longest is shorter than its first", func() { eddy.Backoff(time.Minute, time.Second) }},
	}
	for _, tt := range panics {
		t.Run(tt.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("want a panic")
				}
			}()
			tt.f()
		})
	}

	db := testDB(t)
	perform := func(context.Context, note) error { return nil }
	tests := []struct {
		name string
		opts []eddy.Option
		want string
	}{
		{"a task performed twice", []eddy.Option{eddy.Perform(notes, perform), eddy.Perform(notes, perform)}, "twice"},
		{"a zero task", []eddy.Option{eddy.Perform(eddy.Task[note]{}, perform)}, "zero Task"},
		{"no func", []eddy.Option{eddy.Perform(notes, nil)}, "nil func"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := db.Run(context.Background(), tt.opts...)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("Run() error = %v, want one that says %q", err, tt.want)
			}
		})
	}
}
