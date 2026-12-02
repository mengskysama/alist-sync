package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"alist-sync/internal/alist"
	"alist-sync/internal/config"
	"alist-sync/internal/execute"
	"alist-sync/internal/model"
	"alist-sync/internal/plan"
	"alist-sync/internal/scan"
	"alist-sync/internal/state"
)

func Run(ctx context.Context, cfg *config.Config, j config.Job, c *alist.Client, s *state.Store) (*model.Run, error) {
	return run(ctx, cfg, j, c, s, false)
}

func DryRun(ctx context.Context, cfg *config.Config, j config.Job, c *alist.Client, s *state.Store) (*model.Run, error) {
	return run(ctx, cfg, j, c, s, true)
}

func run(ctx context.Context, cfg *config.Config, j config.Job, c *alist.Client, s *state.Store, preview bool) (*model.Run, error) {
	r := &model.Run{
		ID:      model.ID(),
		JobID:   j.ID,
		State:   model.RunScanning,
		Preview: preview,
		Config: struct {
			Alist config.Alist
			Job   config.Job
		}{cfg.Alist, j},
		StartedAt: time.Now().UTC(),
	}
	if !j.Enabled {
		return nil, fmt.Errorf("job %s is disabled", j.ID)
	}
	if err := c.Authenticate(ctx); err != nil {
		return nil, fmt.Errorf("authenticate: %w", err)
	}
	js, err := s.ResolveJob(j, cfg.Alist.URL, !preview)
	if err != nil {
		return nil, err
	}
	r.Mapping = js.Mapping
	if err = s.SaveRun(*r); err != nil {
		return nil, err
	}
	finish := func(cause error) (*model.Run, error) {
		cause = errors.Join(cause, s.ClearRunScans(r.ID))
		ended := time.Now().UTC()
		r.EndedAt = &ended
		if cause != nil {
			r.Error = cause.Error()
			if r.State != model.RunPreview {
				r.State = model.RunFailed
			}
		}
		saveErr := s.SaveRun(*r)
		return r, errors.Join(cause, saveErr)
	}
	if !preview {
		if err = markInterruptedSubmissions(s, *js); err != nil {
			return finish(err)
		}
	}
	slog.Info("scan phase started; no remote writes until full plan is ready", "job", j.ID, "run", r.ID)
	if err = scan.Source(ctx, c, s, j, js, r); err != nil {
		return finish(err)
	}
	if !preview {
		if err = s.SaveJob(*js); err != nil {
			return finish(err)
		}
	}
	if err = scan.Target(ctx, c, s, j, *js, r); err != nil {
		return finish(err)
	}
	scanned := time.Now().UTC()
	r.ScanCompletedAt = &scanned
	r.State = model.RunPlanning
	if err = s.SaveRun(*r); err != nil {
		return finish(err)
	}
	if err = plan.Build(s, j, *js, r, preview); err != nil {
		return finish(err)
	}
	slog.Info("full plan ready", "job", j.ID, "run", r.ID, "files", r.Stats.Files, "copies", r.Stats.CopyPlanned, "mkdirs", r.Stats.MkdirPlanned, "skipped", r.Stats.Skipped, "deletes", r.Stats.DeletePlanned, "preview", preview)
	if preview {
		if r.Stats.Conflicts > 0 || r.Stats.Uncertain > 0 {
			return finish(&model.AttentionError{Err: fmt.Errorf("plan has %d conflicts and %d uncertain operations", r.Stats.Conflicts, r.Stats.Uncertain)})
		}
		return finish(nil)
	}
	executor := execute.Executor{Client: c, Store: s}
	if err = executor.SweepTasks(ctx, j.ID, js.Mapping); err != nil {
		return finish(err)
	}
	err = executor.Run(ctx, j, *js, r)
	if sweepErr := executor.SweepTasks(ctx, j.ID, js.Mapping); sweepErr != nil {
		err = errors.Join(err, sweepErr)
	}
	if pending, countErr := s.PendingTaskCount(j.ID, c.Instance()); countErr != nil {
		err = errors.Join(err, countErr)
	} else {
		r.Stats.TaskCleanupPending = pending
		if pending > 0 {
			err = errors.Join(err, fmt.Errorf("%d terminal AList task records await cleanup", pending))
		}
	}
	if err == nil && (r.Stats.Conflicts > 0 || r.Stats.Uncertain > 0) {
		err = fmt.Errorf("run has %d conflicts and %d uncertain operations", r.Stats.Conflicts, r.Stats.Uncertain)
	}
	if (r.Stats.Uncertain > 0 || r.Stats.Conflicts > 0) && err != nil {
		err = &model.AttentionError{Err: err}
	}
	if err == nil {
		r.State = model.RunFinished
	}
	return finish(err)
}

// markInterruptedSubmissions flags copy submissions that were interrupted before a task ID was recorded.
func markInterruptedSubmissions(s *state.Store, job model.JobState) error {
	return s.ForEachActiveAction(job.ID, job.Mapping, func(a model.Action) error {
		if a.Kind != model.ActionCopy || a.Phase != model.PhaseSubmitting || a.TaskID != "" {
			return nil
		}
		a.Phase = model.PhaseUncertain
		a.ResumePhase = model.PhaseSubmitting
		a.Error = "copy submission was interrupted without a confirmed task ID"
		return s.SaveAction(&a)
	})
}

func Check(ctx context.Context, cfg *config.Config, j config.Job, c *alist.Client) error {
	if err := c.Authenticate(ctx); err != nil {
		return err
	}
	source, err := c.Reader(j.Source).Find(ctx, j.Source.Root())
	if err != nil {
		return err
	}
	if source == nil {
		return fmt.Errorf("source root does not exist: %s", j.Source.Root())
	}
	dst, err := c.Reader(j.Destination).Find(ctx, j.Destination.Root())
	if err != nil {
		return err
	}
	if dst != nil && !dst.IsDir {
		return fmt.Errorf("destination is not a directory")
	}
	slog.Info("connection and paths verified", "job", j.ID, "source", j.Source.Root(), "destination", j.Destination.Root(), "destination_exists", dst != nil, "source_list_interval", j.Source.ListInterval.Value(), "destination_list_interval", j.Destination.ListInterval.Value())
	return nil
}

func Disable(s *state.Store, cfg *config.Config) error {
	for _, j := range cfg.Jobs {
		if j.Enabled {
			continue
		}
		err := s.Transaction(func(tx *state.Store) error {
			js, err := tx.ResolveJob(j, cfg.Alist.URL, true)
			if err != nil {
				return err
			}
			if err := tx.ForEachActiveAction(j.ID, js.Mapping, func(a model.Action) error {
				if a.IsPendingDeletion() {
					a.Phase = model.PhaseCanceled
					return tx.SaveAction(&a)
				}
				return nil
			}); err != nil {
				return err
			}
			return tx.ForEachEntry(j.ID, js.Mapping, func(e model.Entry) error {
				if !e.ClearMissing() {
					return nil
				}
				return tx.SaveEntry(e)
			})
		})
		if err != nil {
			return err
		}
	}
	return nil
}
