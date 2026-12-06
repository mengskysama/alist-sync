package execute

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path"
	"sync"
	"time"

	"alist-sync/internal/alist"
	"alist-sync/internal/config"
	"alist-sync/internal/model"
	"alist-sync/internal/plan"
	"alist-sync/internal/scan"
	"alist-sync/internal/state"
)

type Executor struct {
	Client *alist.Client
	Store  *state.Store
}

func (e *Executor) Run(ctx context.Context, j config.Job, js model.JobState, inv scan.Inventory, p *plan.Plan, r *model.Run) error {
	r.State = model.RunExecuting
	if err := e.Store.SaveRun(*r); err != nil {
		return err
	}

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	progress := &runProgress{store: e.Store, jobID: j.ID, run: r, totalFiles: len(p.Copies)}

	// Create empty directories serially in path order before file workers start.
	for _, rel := range p.Mkdirs {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		err := e.Client.Mkdir(ctx, path.Join(j.Destination.Root(), rel))
		if alist.IsUnauthorized(err) {
			cancel(err)
		}
		progress.recordMkdir(ctx, rel, err)
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}

	return e.runFileOps(ctx, cancel, j, js, inv, p, progress)
}

type fileWork struct {
	copyOp   *plan.CopyOp
	deleteOp *plan.DeleteOp
}

func (e *Executor) runFileOps(ctx context.Context, cancel context.CancelCauseFunc, j config.Job, js model.JobState, inv scan.Inventory, p *plan.Plan, progress *runProgress) error {
	progress.log("started")
	stopProgress := make(chan struct{})
	progressDone := make(chan struct{})
	go progress.logPeriodically(stopProgress, progressDone)

	queue := make(chan fileWork)
	var workers sync.WaitGroup
	for range e.Client.Concurrency() {
		workers.Go(func() {
			for work := range queue {
				if ctx.Err() != nil {
					return
				}
				if work.copyOp != nil {
					progress.startCopy()
					err := e.runCopy(ctx, j, js, *work.copyOp)
					if alist.IsUnauthorized(err) {
						cancel(err)
					}
					progress.recordCopy(ctx, work.copyOp.Rel, err)
				} else if work.deleteOp != nil {
					deleted, conflict, err := e.runDelete(ctx, j, js, inv, *work.deleteOp)
					if alist.IsUnauthorized(err) {
						cancel(err)
					}
					progress.recordDelete(ctx, work.deleteOp.Rel, deleted, conflict, err)
				}
			}
		})
	}

	enqueue := func(w fileWork) bool {
		select {
		case queue <- w:
			return true
		case <-ctx.Done():
			return false
		}
	}
	for i := range p.Copies {
		if !enqueue(fileWork{copyOp: &p.Copies[i]}) {
			break
		}
	}
	if ctx.Err() == nil {
		for i := range p.Deletes {
			if !enqueue(fileWork{deleteOp: &p.Deletes[i]}) {
				break
			}
		}
	}

	close(queue)
	workers.Wait()
	close(stopProgress)
	<-progressDone
	progress.log("finished")

	if err := context.Cause(ctx); err != nil {
		return err
	}
	return progress.firstErr
}

func (e *Executor) runCopy(ctx context.Context, j config.Job, js model.JobState, op plan.CopyOp) error {
	slog.Info("executing", "job", j.ID, "path", op.Rel, "kind", "copy", "reason", op.Reason)

	// If resuming a previous AList task, poll it to completion without resubmitting stale metadata.
	if op.Inflight != nil {
		succeeded, err := e.pollTask(ctx, j, js, op.Rel, op.Source, op.Inflight.TaskID)
		if err != nil {
			return err
		}
		if succeeded {
			return nil
		}
		return fmt.Errorf("resumed AList copy task %s did not succeed", op.Inflight.TaskID)
	}

	final := path.Join(j.Destination.Root(), op.Rel)
	for attempt := 1; attempt <= j.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		taskID, err := e.Client.Copy(ctx, scan.SourcePath(j, js, op.Rel), path.Dir(final))
		if err != nil {
			return err
		}
		ic := model.InflightCopy{
			JobID:     j.ID,
			Mapping:   js.Mapping,
			Rel:       op.Rel,
			TaskID:    taskID,
			Source:    op.Source,
			CreatedAt: time.Now().UTC(),
		}
		if err := e.Store.SaveInflightCopy(ic); err != nil {
			return err
		}

		succeeded, err := e.pollTask(ctx, j, js, op.Rel, op.Source, taskID)
		if succeeded || err != nil {
			return err
		}
		if attempt == j.MaxAttempts {
			return fmt.Errorf("AList copy failed after %d attempts", j.MaxAttempts)
		}
		delay := alist.Backoff(max(time.Second, j.PollInterval.Value()), time.Minute, attempt)
		slog.Warn("copy failed, retrying", "job", j.ID, "path", op.Rel, "attempt", attempt, "sleep_for", delay)
		if err := alist.Wait(ctx, delay); err != nil {
			return err
		}
	}
	return nil
}

// pollTask waits for a submitted AList task to finish.
// Returns (true, nil) on success, (false, nil) when AList explicitly failed/canceled (caller may retry),
// or (false, err) on query/context errors.
func (e *Executor) pollTask(ctx context.Context, j config.Job, js model.JobState, rel string, source model.Object, taskID string) (bool, error) {
	for {
		task, err := e.Client.Task(ctx, taskID)
		if err != nil {
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			if alist.IsNotFound(err) {
				// AList lost the task record (e.g., after restart); drop inflight so next round re-copies.
				if delErr := e.Store.DeleteInflightCopy(j.ID, js.Mapping, rel); delErr != nil {
					return false, errors.Join(err, delErr)
				}
			}
			return false, err
		}

		switch {
		case task.State.InProgress():
			if err := alist.Wait(ctx, j.PollInterval.Value()); err != nil {
				return false, err
			}
		case task.State == model.TaskSucceeded:
			if err := e.commitCopy(j, js, rel, source); err != nil {
				return false, err
			}
			e.cleanupRemoteTask(ctx, taskID)
			return true, nil
		case task.State.Terminal():
			if err := e.Store.DeleteInflightCopy(j.ID, js.Mapping, rel); err != nil {
				return false, err
			}
			e.cleanupRemoteTask(ctx, taskID)
			slog.Warn("AList copy task did not succeed", "job", j.ID, "path", rel, "task", taskID, "state", task.State, "error", task.Error)
			return false, nil
		default:
			return false, fmt.Errorf("unknown AList task state %d", task.State)
		}
	}
}

func (e *Executor) commitCopy(j config.Job, js model.JobState, rel string, source model.Object) error {
	return e.Store.Transaction(func(tx *state.Store) error {
		entry := model.Entry{
			JobID:         j.ID,
			Mapping:       js.Mapping,
			Rel:           rel,
			Source:        source,
			PolicyVersion: js.PolicyVersion,
			SucceededAt:   time.Now().UTC(),
		}
		if err := tx.SaveEntry(entry); err != nil {
			return err
		}
		return tx.DeleteInflightCopy(j.ID, js.Mapping, rel)
	})
}

func (e *Executor) cleanupRemoteTask(ctx context.Context, taskID string) {
	if err := e.Client.DeleteTask(ctx, taskID); err != nil {
		slog.Warn("failed to delete finished AList task record", "task", taskID, "error", err)
	}
}

func (e *Executor) runDelete(ctx context.Context, j config.Job, js model.JobState, inv scan.Inventory, op plan.DeleteOp) (deleted, conflict bool, err error) {
	slog.Info("executing", "job", j.ID, "path", op.Rel, "kind", "delete")

	var src *model.Object
	if js.SourceIsFile {
		src, err = e.Client.Reader(j.Source).FindInParent(ctx, j.Source.Root())
	} else {
		src, err = scan.Refresh(ctx, e.Client, j.Source, inv.Source, op.Rel)
	}
	if err != nil {
		return false, false, err
	}
	entry := op.Entry
	if src != nil {
		// Source reappeared before deletion; clear the missing timer.
		entry.ClearMissing()
		return false, false, e.Store.SaveEntry(entry)
	}

	dst, err := scan.Refresh(ctx, e.Client, j.Destination, inv.Target, op.Rel)
	if err != nil {
		return false, false, err
	}
	if dst == nil {
		entry.MarkTargetDeleted()
		return true, false, e.Store.SaveEntry(entry)
	}
	if dst.IsDir {
		return false, true, fmt.Errorf("destination is a directory")
	}

	final := path.Join(j.Destination.Root(), op.Rel)
	if err := e.Client.Remove(ctx, final); err != nil {
		return false, false, err
	}
	after, err := e.Client.Reader(j.Destination).InDirectory(ctx, path.Dir(final), path.Base(final))
	if err != nil {
		return false, false, fmt.Errorf("verify deletion: %w", err)
	}
	if after != nil {
		if after.IsDir {
			return false, true, fmt.Errorf("destination is a directory")
		}
		return false, false, fmt.Errorf("destination still visible after deletion")
	}
	entry.MarkTargetDeleted()
	return true, false, e.Store.SaveEntry(entry)
}
