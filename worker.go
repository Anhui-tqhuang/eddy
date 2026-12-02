package eddy

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
)

// runtime is what the workers share: config, the merged handlers, object
// locks and the middleware-wrapped handler.
type runtime struct {
	cfg      *config
	pool     *pgxpool.Pool
	handlers map[string]handler
	resyncs  map[string]resync
	locks    objectLocker
	chain    Handler
}

func newRuntime(cfg *config, pool *pgxpool.Pool) (*runtime, error) {
	handlers, resyncs, err := cfg.plan()
	if err != nil {
		return nil, err
	}
	rt := &runtime{cfg: cfg, pool: pool, handlers: handlers, resyncs: resyncs}
	if cfg.objectLocks {
		rt.locks = &advisoryLocks{pool: pool, local: newProcessLocks()}
	} else {
		rt.locks = newProcessLocks()
	}
	h := rt.reconcile
	for i := len(cfg.middleware) - 1; i >= 0; i-- {
		h = cfg.middleware[i](h)
	}
	rt.chain = h
	return rt, nil
}

type jobKey struct{}

// reconcile is the innermost handler: it runs the kind's reconciler and
// records the outcome.
func (rt *runtime) reconcile(ctx context.Context, ref Ref) error {
	h, ok := rt.handlers[ref.kind]
	if !ok {
		return fmt.Errorf("%w %q", ErrUnknownKind, ref.kind)
	}
	job, _ := ctx.Value(jobKey{}).(*river.Job[reconcileJob])
	start := time.Now()
	err := h(ctx, rt.pool, job.Args)
	rt.record(ctx, ref, job, err, time.Since(start))
	return err
}

func (rt *runtime) record(ctx context.Context, ref Ref, job *river.Job[reconcileJob], err error, took time.Duration) {
	rec, ok := rt.cfg.recorders[ref.kind]
	if !ok {
		return
	}
	o := Outcome{Attempt: job.Attempt, Duration: took}
	if after, retry := RetryDelay(err); retry && !IsPermanent(err) {
		o.RetryAfter = after
	} else {
		o.Err = err
		o.Final = err == nil || IsPermanent(err) || job.Attempt >= job.MaxAttempts
	}
	// Record even when the reconcile timed out or was cancelled.
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if rerr := rec(rctx, ref.id, o); rerr != nil {
		rt.cfg.logger.WarnContext(ctx, "eddy: record status failed", "ref", ref.String(), "error", rerr)
	}
}

// reconcileWorker is the River worker for reconcile jobs.
type reconcileWorker struct {
	river.WorkerDefaults[reconcileJob]
	rt *runtime
}

func (w *reconcileWorker) Timeout(*river.Job[reconcileJob]) time.Duration {
	return w.rt.cfg.jobTimeout
}

func (w *reconcileWorker) Work(ctx context.Context, job *river.Job[reconcileJob]) error {
	return againShortly(ctx, func() error { return w.once(ctx, job) })
}

// once is one reconcile of the job's object.
func (w *reconcileWorker) once(ctx context.Context, job *river.Job[reconcileJob]) error {
	ref := job.Args.ref()

	release, busy, err := w.rt.locks.acquire(ctx, ref)
	if err != nil {
		return err
	}
	if busy {
		return river.JobSnooze(busyRetry)
	}
	ctx = withAttempt(ctx, job.Attempt)
	ctx = context.WithValue(ctx, jobKey{}, job)
	err = w.rt.chain(ctx, ref)
	release()

	if err == nil {
		return nil
	}
	if IsPermanent(err) {
		w.rt.cfg.logger.WarnContext(ctx, "eddy: reconcile failed for good", "ref", ref.String(), "error", err)
		return river.JobCancel(err)
	}
	if after, retry := RetryDelay(err); retry {
		// Another job for this object already waits (a write during this run): it carries
		// on, and this one finishes rather than starting a second retry loop.
		if others, werr := waitingJobs(ctx, w.rt.pool, []reconcileJob{job.Args}, job.ID); werr == nil && len(others) > 0 {
			return nil
		}
		return retryAfter(after)
	}
	w.rt.cfg.logger.WarnContext(ctx, "eddy: reconcile failed", "ref", ref.String(), "attempt", job.Attempt, "error", err)
	return fmt.Errorf("reconcile %s: %w", ref, err)
}

// resyncWorker enqueues every object of one kind.
type resyncWorker struct {
	river.WorkerDefaults[resyncJob]
	rt *runtime
}

func (w *resyncWorker) Work(ctx context.Context, job *river.Job[resyncJob]) error {
	kind := job.Args.Object
	rs, ok := w.rt.resyncs[kind]
	if !ok {
		return river.JobCancel(fmt.Errorf("%w %q", ErrUnknownKind, kind))
	}
	ids, err := rs.list(ctx, w.rt.pool)
	if err != nil {
		return fmt.Errorf("resync %s: list: %w", kind, err)
	}
	client := river.ClientFromContext[pgx.Tx](ctx)
	// One waiting job per object (see merge.go): cancel any extra ones first.
	extra, err := extraWaitingJobs(ctx, w.rt.pool, kind)
	if err != nil {
		return fmt.Errorf("resync %s: %w", kind, err)
	}
	for _, id := range extra {
		if _, err := client.JobCancel(ctx, id); err != nil {
			return fmt.Errorf("resync %s: cancel extra job %d: %w", kind, id, err)
		}
	}
	for start := 0; start < len(ids); start += insertBatch {
		batch := ids[start:min(start+insertBatch, len(ids))]
		jobs := make([]reconcileJob, len(batch))
		for i, id := range batch {
			jobs[i] = reconcileJob{Object: kind, ID: id, set: w.rt.cfg.settings[kind]}
		}
		// An object whose job already waits is left alone (see merge.go).
		waiting, err := waitingJobs(ctx, w.rt.pool, jobs, 0)
		if err != nil {
			return fmt.Errorf("resync %s: %w", kind, err)
		}
		params := make([]river.InsertManyParams, 0, len(jobs))
		for i, j := range jobs {
			if _, ok := waiting[i]; !ok {
				params = append(params, river.InsertManyParams{Args: j, InsertOpts: j.insertOpts(w.rt.cfg.queue)})
			}
		}
		if len(params) == 0 {
			continue
		}
		if _, err := client.InsertMany(ctx, params); err != nil {
			return fmt.Errorf("resync %s: enqueue: %w", kind, err)
		}
	}
	w.rt.cfg.logger.DebugContext(ctx, "eddy: resync enqueued", "kind", kind, "count", len(ids))
	return nil
}

// addWorkers registers eddy's workers on ws.
func (rt *runtime) addWorkers(ws *river.Workers) {
	river.AddWorker(ws, &reconcileWorker{rt: rt})
	river.AddWorker(ws, &resyncWorker{rt: rt})
	river.AddWorker(ws, &taskWorker{rt: rt})
}

// queues returns the shared queue plus one per kind or task declared with
// MaxWorkers.
func (rt *runtime) queues() map[string]river.QueueConfig {
	qs := map[string]river.QueueConfig{rt.cfg.queue: {MaxWorkers: rt.cfg.workers}}
	for kind := range rt.handlers {
		if set := rt.cfg.settings[kind]; set.workers > 0 {
			qs[queueFor(rt.cfg.queue, kind, set)] = river.QueueConfig{MaxWorkers: set.workers}
		}
	}
	rt.taskQueues(qs)
	return qs
}

// periodicJobs returns one resync job per resynced kind.
func (rt *runtime) periodicJobs() []*river.PeriodicJob {
	jobs := make([]*river.PeriodicJob, 0, len(rt.resyncs))
	for kind, rs := range rt.resyncs {
		jobs = append(jobs, river.NewPeriodicJob(
			river.PeriodicInterval(rs.every),
			func() (river.JobArgs, *river.InsertOpts) {
				return resyncJob{Object: kind}, &river.InsertOpts{Queue: rt.cfg.queue}
			},
			&river.PeriodicJobOpts{RunOnStart: true},
		))
	}
	return jobs
}

// shortWait is the most a worker waits out of a job's Retries itself. River makes a
// snoozed job runnable again only when its scheduler next runs, every few
// seconds, and fetches one made runnable only at its next poll, about a
// second: a retry of a moment would wait seconds. One this short is waited
// out in the worker, the object's lock given back meanwhile, and the work
// done again there, within the job's timeout.
const shortWait = time.Second

// passFloor is the least a pass waited out in the worker costs, and waits:
// a Retry(0) is "again soon", not "again at once, for ever".
const passFloor = 50 * time.Millisecond

// again is a short Retry, to be waited out in the worker.
type again struct{ after time.Duration }

func (a *again) Error() string { return "again after " + a.after.String() }

// retryAfter is what a worker returns for a Retry after d.
func retryAfter(d time.Duration) error {
	if d <= shortWait {
		return &again{after: d}
	}
	return river.JobSnooze(d)
}

// againShortly does work until it asks for no short Retry, waiting out each
// one, for at most shortWait in all: past that the job is snoozed, so that
// one that retries for ever does not keep its worker. A job whose time runs
// out meanwhile is handed back, runnable at once.
func againShortly(ctx context.Context, work func() error) error {
	left := shortWait
	for {
		err := work()
		var a *again
		if !errors.As(err, &a) {
			return err
		}
		// Each pass costs at least passFloor of the budget, so a Retry of
		// nothing (or of a moment) runs a bounded number of times here.
		wait := max(a.after, passFloor)
		if wait > left {
			return river.JobSnooze(a.after)
		}
		left -= wait
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return river.JobSnooze(0)
		}
	}
}
