package execute

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path"
	"sync"

	"alist-sync/internal/alist"
	"alist-sync/internal/config"
	"alist-sync/internal/model"
	"alist-sync/internal/state"
)

type Executor struct {
	Client *alist.Client
	Store  *state.Store
}

func (e *Executor) Run(ctx context.Context, j config.Job, js model.JobState, r *model.Run) error {
	if r.State != model.RunReady {
		return fmt.Errorf("execution requires a complete ready plan")
	}
	r.State = model.RunExecuting
	if err := e.Store.SaveRun(*r); err != nil {
		return err
	}
	totalFiles, err := e.Store.CopyActionCount(j.ID, js.Mapping, r.ID)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	progress := &runProgress{store: e.Store, jobID: j.ID, run: r, totalFiles: totalFiles}
	runAction := func(a model.Action) {
		copyStarted := false
		if a.Kind == model.ActionCopy {
			progress.startCopy()
			copyStarted = true
		}
		err := e.Action(ctx, j, js, &a)
		if alist.IsUnauthorized(err) {
			cancel(err)
		}
		progress.record(ctx, a, err, copyStarted)
	}

	// The path order processes ancestor directories before the file workers start.
	if err := e.Store.ForEachRunAction(j.ID, js.Mapping, r.ID, func(a model.Action) error {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		if a.Kind == model.ActionMkdir {
			runAction(a)
		}
		return context.Cause(ctx)
	}); err != nil {
		return err
	}
	return e.runFiles(ctx, js.Mapping, progress, runAction)
}

func (e *Executor) runFiles(ctx context.Context, mapping int, progress *runProgress, runAction func(model.Action)) error {
	progress.log("started")
	stopProgress := make(chan struct{})
	progressDone := make(chan struct{})
	go progress.logPeriodically(stopProgress, progressDone)

	queue := make(chan model.Action)
	var workers sync.WaitGroup
	for i := 0; i < e.Client.Concurrency(); i++ {
		workers.Go(func() {
			for a := range queue {
				if ctx.Err() != nil {
					return
				}
				runAction(a)
			}
		})
	}
	err := e.Store.ForEachRunAction(progress.jobID, mapping, progress.run.ID, func(a model.Action) error {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		if a.Kind == model.ActionMkdir || a.Phase == model.PhaseDeleteWait {
			return nil
		}
		select {
		case queue <- a:
			return nil
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	})
	close(queue)
	workers.Wait()
	close(stopProgress)
	<-progressDone
	progress.log("finished")

	if err != nil {
		return err
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	return progress.firstErr
}

func (e *Executor) Action(ctx context.Context, j config.Job, js model.JobState, a *model.Action) error {
	slog.Info("executing", "job", j.ID, "path", a.Rel, "kind", a.Kind, "phase", a.Phase)
	switch a.Kind {
	case model.ActionDelete:
		return e.delete(ctx, j, js, a)
	case model.ActionMkdir:
		if a.Phase == model.PhaseUncertain {
			return fmt.Errorf("directory creation requires reconciliation: %s", a.Error)
		}
		if err := e.Client.Mkdir(ctx, path.Join(j.Destination.Root(), a.Rel)); err != nil {
			return e.remoteError(a, err)
		}
		return e.setPhase(a, model.PhaseSucceeded)
	case model.ActionCopy:
		return e.copy(ctx, j, js, a)
	default:
		return fmt.Errorf("unknown action kind %q", a.Kind)
	}
}

func (e *Executor) fail(a *model.Action, phase model.ActionPhase, err error) error {
	a.Phase, a.Error = phase, err.Error()
	if saveErr := e.Store.SaveAction(a); saveErr != nil {
		return errors.Join(err, saveErr)
	}
	return err
}

func (e *Executor) remoteError(a *model.Action, err error) error {
	// Check UncertainError before context errors: a cancellation or timeout after
	// HTTP dispatch wraps the error as uncertain, whereas pre-dispatch cancellation
	// or 401 leaves the remote untouched so we can safely roll the phase back.
	var uncertain *alist.UncertainError
	if errors.As(err, &uncertain) {
		a.ResumePhase = a.Phase
		return e.fail(a, model.PhaseUncertain, err)
	}
	if alist.IsUnauthorized(err) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		switch a.Phase {
		case model.PhaseSubmitting:
			a.Attempts--
			a.Phase = model.PhasePlanned
		case model.PhaseDeleting:
			a.Phase = model.PhaseDeleteReady
		}
		return e.fail(a, a.Phase, err)
	}
	return e.fail(a, model.PhaseFailed, err)
}

func (e *Executor) setPhase(a *model.Action, phase model.ActionPhase) error {
	a.Phase, a.Error = phase, ""
	return e.Store.SaveAction(a)
}

func (e *Executor) conflict(a *model.Action, message string) error {
	return e.fail(a, model.PhaseConflict, errors.New(message))
}
