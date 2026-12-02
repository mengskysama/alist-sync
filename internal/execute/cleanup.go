package execute

import (
	"context"
	"errors"
	"log/slog"

	"alist-sync/internal/alist"
	"alist-sync/internal/model"
)

func (e *Executor) removeTask(ctx context.Context, task model.TaskRecord) error {
	err := e.Client.DeleteTask(ctx, task.ID)
	if err != nil {
		task.Error = err.Error()
		task.CleanupPending = true
		slog.Warn("task record cleanup will be retried", "task", task.ID, "error", err)
	} else {
		task.Error = ""
		task.CleanupPending = false
		slog.Debug("removed terminal AList task record", "task", task.ID)
	}
	saveErr := e.Store.SaveTask(task)
	if alist.IsUnauthorized(err) {
		return errors.Join(err, saveErr)
	}
	return saveErr
}

func (e *Executor) finishTask(ctx context.Context, a model.Action, taskState model.TaskState) error {
	if !taskState.Terminal() {
		return nil
	}
	record, err := e.Store.Task(e.Client.Instance(), a.TaskID)
	if err != nil {
		return err
	}
	if record != nil && !record.CleanupPending {
		return nil
	}
	record = &model.TaskRecord{
		Instance:       e.Client.Instance(),
		ID:             a.TaskID,
		ActionID:       a.ID,
		JobID:          a.JobID,
		State:          taskState,
		CleanupPending: true,
	}
	if err = e.Store.SaveTask(*record); err != nil {
		return err
	}
	return e.removeTask(ctx, *record)
}

// SweepTasks removes terminal AList task records owned by this tool after saving their outcome locally.
func (e *Executor) SweepTasks(ctx context.Context, jobID string, mapping int) error {
	if err := e.Store.ForEachPendingTask(jobID, e.Client.Instance(), func(record model.TaskRecord) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return e.removeTask(ctx, record)
	}); err != nil {
		return err
	}
	return e.Store.ForEachActiveAction(jobID, mapping, func(a model.Action) error {
		return e.observeTask(ctx, a)
	})
}

func (e *Executor) observeTask(ctx context.Context, a model.Action) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if a.Kind != model.ActionCopy || a.TaskID == "" {
		return nil
	}
	record, err := e.Store.Task(e.Client.Instance(), a.TaskID)
	if err != nil || record != nil {
		return err
	}
	task, err := e.Client.Task(ctx, a.TaskID)
	if alist.IsNotFound(err) {
		return nil
	}
	if err != nil {
		if alist.IsUnauthorized(err) || ctx.Err() != nil {
			return err
		}
		slog.Warn("could not inspect owned task for cleanup", "task", a.TaskID, "error", err)
		return nil
	}
	return e.finishTask(ctx, a, task.State)
}
