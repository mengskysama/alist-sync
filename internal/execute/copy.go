package execute

import (
	"context"
	"fmt"
	"path"
	"time"

	"alist-sync/internal/alist"
	"alist-sync/internal/config"
	"alist-sync/internal/model"
	"alist-sync/internal/scan"
	"alist-sync/internal/state"
)

func (e *Executor) copy(ctx context.Context, j config.Job, js model.JobState, a *model.Action) error {
	switch a.Phase {
	case model.PhaseUncertain:
		if a.ResumePhase != model.PhaseCopying || a.TaskID == "" {
			return fmt.Errorf("copy submission outcome requires reconciliation: %s", a.Error)
		}
		if err := e.setPhase(a, model.PhaseCopying); err != nil {
			return err
		}
	case model.PhaseSubmitting:
		a.ResumePhase = model.PhaseSubmitting
		return e.fail(a, model.PhaseUncertain, fmt.Errorf("copy submission was interrupted without a confirmed task ID"))
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		switch a.Phase {
		case model.PhasePlanned, model.PhaseRetryWait:
			if err := e.submitCopy(ctx, j, js, a); err != nil {
				return err
			}
		case model.PhaseCopying:
			if err := e.pollCopy(ctx, j, js, a); err != nil || a.Phase == model.PhaseSucceeded {
				return err
			}
		case model.PhaseSucceeded:
			return nil
		default:
			return fmt.Errorf("cannot execute direct copy phase %q", a.Phase)
		}
	}
}

func (e *Executor) submitCopy(ctx context.Context, j config.Job, js model.JobState, a *model.Action) error {
	if a.Attempts >= j.MaxAttempts {
		return e.fail(a, model.PhaseFailed, fmt.Errorf("copy attempts exhausted"))
	}
	if a.RetryAt != nil {
		if remaining := time.Until(*a.RetryAt); remaining > 0 {
			if err := alist.Wait(ctx, remaining); err != nil {
				return err
			}
		}
		a.RetryAt = nil
	}
	a.Attempts++
	a.TaskID = ""
	if err := e.setPhase(a, model.PhaseSubmitting); err != nil {
		return err
	}
	final := path.Join(j.Destination.Root(), a.Rel)
	id, err := e.Client.Copy(ctx, scan.SourcePath(j, js, a.Rel), path.Dir(final))
	if err != nil {
		return e.remoteError(a, err)
	}
	a.TaskID = id
	return e.setPhase(a, model.PhaseCopying)
}

func (e *Executor) pollCopy(ctx context.Context, j config.Job, js model.JobState, a *model.Action) error {
	task, err := e.taskResult(ctx, a)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if alist.IsUnauthorized(err) {
			return err
		}
		a.ResumePhase = model.PhaseCopying
		return e.fail(a, model.PhaseUncertain, err)
	}

	switch {
	case task.State.InProgress():
		return alist.Wait(ctx, j.PollInterval.Value())
	case task.State.Terminal():
		if err := e.finishTask(ctx, *a, task.State); err != nil {
			return err
		}
		if task.State == model.TaskSucceeded {
			return e.commitCopy(j, js, a)
		}
		return e.retryCopy(j, a, task)
	default:
		a.ResumePhase = model.PhaseCopying
		return e.fail(a, model.PhaseUncertain, fmt.Errorf("unknown AList task state %d", task.State))
	}
}

func (e *Executor) retryCopy(j config.Job, a *model.Action, task alist.Task) error {
	if a.Attempts >= j.MaxAttempts {
		return e.fail(a, model.PhaseFailed, fmt.Errorf("AList copy failed (state %d): %s", task.State, task.Error))
	}
	a.TaskID = ""
	delay := alist.Backoff(max(time.Second, j.PollInterval.Value()), time.Minute, a.Attempts)
	retryAt := time.Now().UTC().Add(delay)
	a.RetryAt = &retryAt
	return e.setPhase(a, model.PhaseRetryWait)
}

// taskResult can recover after the remote task record was cleaned up.
func (e *Executor) taskResult(ctx context.Context, a *model.Action) (alist.Task, error) {
	record, err := e.Store.Task(e.Client.Instance(), a.TaskID)
	if err != nil {
		return alist.Task{}, err
	}
	if record != nil {
		return alist.Task{ID: a.TaskID, State: record.State}, nil
	}
	return e.Client.Task(ctx, a.TaskID)
}

func (e *Executor) commitCopy(j config.Job, js model.JobState, a *model.Action) error {
	return e.Store.Transaction(func(tx *state.Store) error {
		// The next complete scan binds the actual target identity.
		entry := model.Entry{
			JobID: j.ID, Mapping: js.Mapping, Rel: a.Rel, Source: a.Source,
			Target: model.Object{Name: path.Base(a.Rel), Size: a.Source.Size}, TargetPending: true,
			PolicyVersion: js.PolicyVersion, SucceededAt: time.Now().UTC(),
		}
		if err := tx.SaveEntry(entry); err != nil {
			return err
		}
		a.Phase, a.Error = model.PhaseSucceeded, ""
		return tx.SaveAction(a)
	})
}
