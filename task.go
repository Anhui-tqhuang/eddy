package eddy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
)

// ErrUnknownTask is returned (and retried) for a task with no Perform
// registered, so tasks enqueued ahead of a rollout are not lost.
var ErrUnknownTask = errors.New("eddy: no Perform registered for task")

// taskSettings are how a task is scheduled and tried again, chosen where
// it is declared so that whoever enqueues it and whoever performs it agree.
type taskSettings struct {
	settings
	attempts       int           // 0 is River's default
	first, longest time.Duration // 0 is River's default backoff
}

// TaskOption configures NewTask: Priority, MaxWorkers, Attempts and Backoff.
type TaskOption interface{ applyTask(*taskSettings) }

type taskOption func(*taskSettings)

func (f taskOption) applyTask(s *taskSettings) { f(s) }

func (f schedulingOption) applyTask(s *taskSettings) { f(&s.settings) }

// Attempts sets how many times a task is tried before it is given up on.
// The default is River's (25). Retry does not use an attempt.
func Attempts(n int) TaskOption {
	if n < 1 {
		panic(fmt.Sprintf("eddy: Attempts(%d): need at least 1", n))
	}
	return taskOption(func(s *taskSettings) { s.attempts = n })
}

// Backoff sets how long a task waits after an attempt fails: first after the
// first, twice as long after each one after that, never more than longest.
// The default is River's backoff, which grows with the fourth power of the
// attempt.
func Backoff(first, longest time.Duration) TaskOption {
	if first <= 0 || longest < first {
		panic(fmt.Sprintf("eddy: Backoff(%v, %v): first must be positive and longest at least first", first, longest))
	}
	return taskOption(func(s *taskSettings) { s.first, s.longest = first, longest })
}

// BackoffAfter is how long Backoff(first, longest) waits after the
// attempt-th attempt failed.
func BackoffAfter(first, longest time.Duration, attempt int) time.Duration {
	wait := first
	for range max(attempt-1, 0) {
		if wait >= longest {
			break
		}
		wait *= 2
	}
	return min(wait, longest)
}

// Task names a kind of one-off job that carries its own payload: send an
// email, report a usage event, deliver an audit record. Where a Kind or a
// Table names an object to converge, and two writes of one object are one
// reconcile, every task enqueued is performed, each with its payload.
// Declare one per kind of task and share it between whoever enqueues and the
// controller:
//
//	var Emails = eddy.NewTask[Email]("email", eddy.Attempts(10))
//
// T must round-trip through encoding/json.
type Task[T any] struct {
	name string
	set  taskSettings
}

// NewTask returns the Task called name. Names must be unique within a
// controller, and must not be empty.
func NewTask[T any](name string, opts ...TaskOption) Task[T] {
	if name == "" {
		panic("eddy: NewTask: empty name")
	}
	t := Task[T]{name: name}
	for _, opt := range opts {
		opt.applyTask(&t.set)
	}
	return t
}

// Name returns the task's name.
func (t Task[T]) Name() string { return t.name }

// Enqueue schedules the task with payload. On a *Tx it is performed only
// once the transaction commits, and never when it is rolled back; on a *DB
// it is enqueued by itself.
func (t Task[T]) Enqueue(ctx context.Context, s Session, payload T) error {
	if t.name == "" {
		return errors.New("eddy: Enqueue: zero Task (declare one with NewTask)")
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("eddy: %s.Enqueue: encode payload: %w", t.name, err)
	}
	job := taskJob{Task: t.name, Payload: raw}
	return s.within(ctx, func(tx pgx.Tx, db *DB) error {
		if _, err := db.river.InsertTx(ctx, tx, job, job.insertOpts(db.cfg.queue, t.set)); err != nil {
			return fmt.Errorf("eddy: %s.Enqueue: %w", t.name, err)
		}
		return nil
	})
}

// Perform registers f as what performs task t. f gets the payload it was
// enqueued with. Returning an error tries again after the task's Backoff,
// until its Attempts are used; Permanent gives up at once, and Retry waits
// without using an attempt.
func Perform[T any](t Task[T], f func(ctx context.Context, payload T) error) Option {
	return func(c *config) error {
		if t.name == "" {
			return errors.New("eddy: Perform: zero Task (declare one with NewTask)")
		}
		if f == nil {
			return fmt.Errorf("eddy: Perform(%s): nil func", t.name)
		}
		if _, dup := c.tasks[t.name]; dup {
			return fmt.Errorf("eddy: Perform(%s): task registered twice", t.name)
		}
		c.tasks[t.name] = taskReg{set: t.set, perform: func(ctx context.Context, raw json.RawMessage) error {
			var payload T
			if err := json.Unmarshal(raw, &payload); err != nil {
				return Permanent(fmt.Errorf("decode %s payload: %w", t.name, err))
			}
			return f(ctx, payload)
		}}
		return nil
	}
}

// taskReg is what Perform registered for one task.
type taskReg struct {
	set     taskSettings
	perform func(ctx context.Context, payload json.RawMessage) error
}

// taskJob is the River job behind every task: which task, and its payload.
type taskJob struct {
	Task    string          `json:"task"`
	Payload json.RawMessage `json:"payload"`
}

func (taskJob) Kind() string { return "eddy.task" }

// taskQueueBase is what a task's own queue is named after: tasks with
// MaxWorkers get base-task-<name>.
func taskQueueBase(base string) string { return base + "-task" }

func (j taskJob) insertOpts(baseQueue string, set taskSettings) *river.InsertOpts {
	queue := baseQueue
	if set.workers > 0 {
		queue = queueFor(taskQueueBase(baseQueue), j.Task, set.settings)
	}
	return &river.InsertOpts{Queue: queue, Priority: set.priority, MaxAttempts: set.attempts}
}

// taskWorker is the River worker for tasks.
type taskWorker struct {
	river.WorkerDefaults[taskJob]
	rt *runtime
}

func (w *taskWorker) Timeout(*river.Job[taskJob]) time.Duration { return w.rt.cfg.jobTimeout }

// NextRetry follows the task's Backoff, where it has one.
func (w *taskWorker) NextRetry(job *river.Job[taskJob]) time.Time {
	reg, ok := w.rt.cfg.tasks[job.Args.Task]
	if !ok || reg.set.first == 0 {
		return time.Time{}
	}
	return time.Now().Add(BackoffAfter(reg.set.first, reg.set.longest, job.Attempt))
}

func (w *taskWorker) Work(ctx context.Context, job *river.Job[taskJob]) error {
	return againShortly(ctx, func() error { return w.once(ctx, job) })
}

// once is one attempt at the task.
func (w *taskWorker) once(ctx context.Context, job *river.Job[taskJob]) error {
	name := job.Args.Task
	reg, ok := w.rt.cfg.tasks[name]
	if !ok {
		return fmt.Errorf("%w %q", ErrUnknownTask, name)
	}
	err := reg.perform(withAttempt(ctx, job.Attempt), job.Args.Payload)
	if err == nil {
		return nil
	}
	if IsPermanent(err) {
		w.rt.cfg.logger.WarnContext(ctx, "eddy: task failed for good", "task", name, "job", job.ID, "error", err)
		return river.JobCancel(err)
	}
	if after, retry := RetryDelay(err); retry {
		return retryAfter(after)
	}
	w.rt.cfg.logger.WarnContext(ctx, "eddy: task failed", "task", name, "job", job.ID, "attempt", job.Attempt, "error", err)
	return fmt.Errorf("task %s: %w", name, err)
}

// taskQueues are the queues of tasks declared with MaxWorkers.
func (rt *runtime) taskQueues(qs map[string]river.QueueConfig) {
	for name, reg := range rt.cfg.tasks {
		if reg.set.workers > 0 {
			qs[queueFor(taskQueueBase(rt.cfg.queue), name, reg.set.settings)] = river.QueueConfig{MaxWorkers: reg.set.workers}
		}
	}
}

// cloneTasks is for config.with.
func cloneTasks(m map[string]taskReg) map[string]taskReg { return maps.Clone(m) }
