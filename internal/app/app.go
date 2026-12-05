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
			Alist config.Alist `json:"alist"`
			Job   config.Job   `json:"job"`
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
		ended := time.Now().UTC()
		r.EndedAt = &ended
		if cause != nil {
			r.Error = cause.Error()
			if r.State != model.RunPreview {
				r.State = model.RunFailed
			}
		}
		saveErr := s.SaveRun(*r)
		if err := s.PruneRuns(j.ID, state.MaxRunsPerJob); err != nil {
			slog.Warn("prune old runs failed", "job", j.ID, "error", err)
		}
		return r, errors.Join(cause, saveErr)
	}

	entries, err := s.Entries(j.ID, js.Mapping)
	if err != nil {
		return finish(err)
	}

	slog.Info("scan phase started; no remote writes until full plan is ready", "job", j.ID, "run", r.ID)
	srcMap, err := scan.Source(ctx, c, j, js, r)
	if err != nil {
		return finish(err)
	}
	if !preview {
		if err = s.SaveJob(*js); err != nil {
			return finish(err)
		}
	}
	dstMap, err := scan.Target(ctx, c, j, srcMap, entries)
	if err != nil {
		return finish(err)
	}
	inv := scan.Inventory{Source: srcMap, Target: dstMap}

	scanned := time.Now().UTC()
	r.ScanCompletedAt = &scanned
	r.State = model.RunPlanning
	if err = s.SaveRun(*r); err != nil {
		return finish(err)
	}

	p, err := plan.Build(s, j, *js, inv, entries, r, preview)
	if err != nil {
		return finish(err)
	}
	slog.Info("full plan ready", "job", j.ID, "run", r.ID, "files", r.Stats.Files, "copies", r.Stats.CopyPlanned, "mkdirs", r.Stats.MkdirPlanned, "skipped", r.Stats.Skipped, "deletes", r.Stats.DeletePlanned, "preview", preview)
	if preview {
		if r.Stats.Conflicts > 0 {
			return finish(&model.AttentionError{Err: fmt.Errorf("plan has %d conflicts", r.Stats.Conflicts)})
		}
		return finish(nil)
	}

	executor := execute.Executor{Client: c, Store: s}
	err = executor.Run(ctx, j, *js, inv, p, r)
	if err == nil && r.Stats.Conflicts > 0 {
		err = fmt.Errorf("run has %d conflicts", r.Stats.Conflicts)
	}
	if r.Stats.Conflicts > 0 && err != nil {
		err = &model.AttentionError{Err: err}
	}
	if err == nil {
		r.State = model.RunFinished
	}
	return finish(err)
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
			entries, err := tx.Entries(j.ID, js.Mapping)
			if err != nil {
				return err
			}
			for _, e := range entries {
				if !e.ClearMissing() {
					continue
				}
				if err := tx.SaveEntry(e); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}
