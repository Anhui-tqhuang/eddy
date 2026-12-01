package eddy_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Anhui-tqhuang/eddy"
)

// Two controllers on different queues of one database each resync their
// own kinds: a controller schedules its resyncs while it leads, and does
// not leave them to whichever River client leads River's maintenance.
func TestRun_twoControllersOnTwoQueues_eachResyncs(t *testing.T) {
	ctx := context.Background()
	pool := testDB(t).Pool()
	open := func(queue string) *eddy.DB {
		db, err := eddy.Open(ctx, pool, quiet, eddy.WithQueue(queue))
		if err != nil {
			t.Fatal(err)
		}
		return db
	}
	first, second := open("first"), open("second")
	ones, twos := eddy.NewKind[string]("one"), eddy.NewKind[string]("two")
	var oneSeen, twoSeen atomic.Int32
	list := func(context.Context) ([]string, error) { return []string{"all"}, nil }
	run(t, first, eddy.Handle(ones, func(context.Context, string) error { oneSeen.Add(1); return nil }), eddy.Resync(ones, 200*time.Millisecond, list))
	run(t, second, eddy.Handle(twos, func(context.Context, string) error { twoSeen.Add(1); return nil }), eddy.Resync(twos, 200*time.Millisecond, list))
	waitUntil(t, func() bool { return oneSeen.Load() >= 3 && twoSeen.Load() >= 3 })
}
