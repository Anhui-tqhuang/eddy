package eddy

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
)

// Run is the controller: it campaigns for leadership and, while leading,
// works the queue with the reconcilers given in opts. Start it on any number
// of replicas; only the leader reconciles. When leadership is lost it drains
// and campaigns again. It returns nil once ctx is done and in-flight
// reconciles have finished or timed out.
//
//	db.Run(ctx,
//		eddy.Reconcile(Apps, reconcileApp),
//		eddy.Teardown(Apps, teardownApp),
//	)
func (db *DB) Run(ctx context.Context, opts ...Option) error {
	cfg, err := db.cfg.with(opts)
	if err != nil {
		return err
	}
	rt, err := newRuntime(cfg, db.pool)
	if err != nil {
		return err
	}
	elector := cfg.elector
	if elector == nil {
		elector = AdvisoryLock(db.pool, cfg.queue)
	}
	for {
		lead, release, err := elector.Campaign(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("eddy: campaign: %w", err)
		}
		err = db.lead(lead, rt)
		release()
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return nil
		}
		cfg.logger.Warn("eddy: lost leadership, campaigning again")
	}
}

// Leading reports whether Run on this DB currently leads. Wire it to a
// readiness probe if only the leader should count as ready.
func (db *DB) Leading() bool { return db.leading.Load() }

// lead works the queue until lead is cancelled, then drains.
func (db *DB) lead(lead context.Context, rt *runtime) error {
	cfg := rt.cfg
	workers := river.NewWorkers()
	rt.addWorkers(workers)
	// A fresh River client per leadership term.
	// No PeriodicJobs: River runs those on its own leader, one for the
	// whole database, which may be another controller's client on another
	// queue. This controller schedules its resyncs itself while it leads.
	rc, err := river.NewClient(riverpgxv5.New(db.pool), &river.Config{
		Logger:  cfg.logger,
		Queues:  rt.queues(),
		Workers: workers,
	})
	if err != nil {
		return fmt.Errorf("eddy: river client: %w", err)
	}
	// River's own context must outlive lead so that Stop can drain.
	if err := rc.Start(context.WithoutCancel(lead)); err != nil {
		return fmt.Errorf("eddy: start: %w", err)
	}
	db.setLeading(cfg, true)
	cfg.logger.Info("eddy: leading", "queue", cfg.queue, "kinds", len(rt.handlers))
	resyncing := make(chan struct{})
	go func() { defer close(resyncing); rt.resyncWhileLeading(lead, rc) }()
	<-lead.Done()
	<-resyncing
	db.setLeading(cfg, false)
	return stop(rc, cfg)
}

func (db *DB) setLeading(cfg *config, v bool) {
	db.leading.Store(v)
	for _, f := range cfg.onLeadership {
		f(v)
	}
}

// stop drains rc, cancelling in-flight reconciles if that takes too long.
func stop(rc *river.Client[pgx.Tx], cfg *config) error {
	stopCtx, cancel := context.WithTimeout(context.Background(), cfg.shutdownTimeout)
	defer cancel()
	if err := rc.Stop(stopCtx); err != nil {
		cfg.logger.Warn("eddy: drain timed out, cancelling in-flight reconciles", "error", err)
		hardCtx, hardCancel := context.WithTimeout(context.Background(), cfg.shutdownTimeout)
		defer hardCancel()
		if err := rc.StopAndCancel(hardCtx); err != nil {
			return fmt.Errorf("eddy: stop: %w", err)
		}
	}
	return nil
}

// resyncWhileLeading enqueues each resynced kind's resync job when the lead
// begins and then at the kind's interval, until lead ends.
func (rt *runtime) resyncWhileLeading(lead context.Context, rc *river.Client[pgx.Tx]) {
	if len(rt.resyncs) == 0 {
		return
	}
	due := make(map[string]time.Time, len(rt.resyncs))
	start := time.Now()
	for kind := range rt.resyncs {
		due[kind] = start
	}
	for {
		now := time.Now()
		next := now.Add(time.Hour)
		for kind, at := range due {
			if !at.After(now) {
				if _, err := rc.Insert(lead, resyncJob{Object: kind}, &river.InsertOpts{Queue: rt.cfg.queue}); err != nil && lead.Err() == nil {
					rt.cfg.logger.WarnContext(lead, "eddy: enqueue resync failed", "kind", kind, "error", err)
				}
				at = now.Add(rt.resyncs[kind].every)
				due[kind] = at
			}
			if at.Before(next) {
				next = at
			}
		}
		select {
		case <-lead.Done():
			return
		case <-time.After(time.Until(next)):
		}
	}
}
