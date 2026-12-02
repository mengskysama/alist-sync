package execute

import (
	"context"
	"fmt"
	"path"
	"time"

	"alist-sync/internal/config"
	"alist-sync/internal/model"
	"alist-sync/internal/scan"
	"alist-sync/internal/state"
)

func (e *Executor) delete(ctx context.Context, j config.Job, js model.JobState, a *model.Action) error {
	if a.Phase == model.PhaseUncertain || a.Phase == model.PhaseDeleting {
		return e.fail(a, model.PhaseUncertain, fmt.Errorf("deletion outcome needs reconciliation before further writes"))
	}
	if a.Phase != model.PhaseDeleteReady {
		return nil
	}

	cancel := func() error { return e.cancelDeletion(j.ID, js.Mapping, a) }
	entry, err := e.Store.Entry(j.ID, js.Mapping, a.Rel)
	if err != nil {
		return err
	}
	if entry == nil || entry.DeleteDueAt == nil || entry.DeleteDueAt.After(time.Now().UTC()) {
		return cancel()
	}

	var src *model.Object
	if js.SourceIsFile {
		src, err = e.Client.Reader(j.Source).FindInParent(ctx, j.Source.Root())
	} else {
		src, err = scan.Refresh(ctx, e.Client, e.Store, j.Source, a.RunID, model.SideSource, a.Rel)
	}
	if err != nil {
		return err
	}
	if src != nil {
		return cancel()
	}

	dst, err := scan.Refresh(ctx, e.Client, e.Store, j.Destination, a.RunID, model.SideTarget, a.Rel)
	if err != nil {
		return err
	}
	if dst == nil {
		return e.commitDeletion(entry, a)
	}
	if dst.IsDir || a.OldTarget == nil || !dst.SameTarget(*a.OldTarget) {
		return e.conflict(a, "destination changed before deletion")
	}
	if err := e.removeAndVerify(ctx, j.Destination, a); err != nil {
		return err
	}
	return e.commitDeletion(entry, a)
}

func (e *Executor) removeAndVerify(ctx context.Context, destination config.Endpoint, a *model.Action) error {
	if err := e.setPhase(a, model.PhaseDeleting); err != nil {
		return err
	}
	final := path.Join(destination.Root(), a.Rel)
	if err := e.Client.Remove(ctx, final); err != nil {
		return e.remoteError(a, err)
	}
	dst, err := e.Client.Reader(destination).InDirectory(ctx, path.Dir(final), path.Base(final))
	switch {
	case err != nil:
		a.ResumePhase = model.PhaseDeleting
		return e.fail(a, model.PhaseUncertain, fmt.Errorf("verify deletion: %w", err))
	case dst == nil:
		return nil
	case dst.SameTarget(*a.OldTarget):
		a.ResumePhase = model.PhaseDeleting
		return e.fail(a, model.PhaseUncertain, fmt.Errorf("original destination still visible after deletion"))
	default:
		return e.conflict(a, "destination still exists after deletion")
	}
}

func (e *Executor) cancelDeletion(jobID string, mapping int, a *model.Action) error {
	return e.Store.Transaction(func(tx *state.Store) error {
		entry, err := tx.Entry(jobID, mapping, a.Rel)
		if err != nil {
			return err
		}
		if entry != nil {
			entry.ClearMissing()
			if err := tx.SaveEntry(*entry); err != nil {
				return err
			}
		}
		a.Phase = model.PhaseCanceled
		return tx.SaveAction(a)
	})
}

func (e *Executor) commitDeletion(entry *model.Entry, a *model.Action) error {
	return e.Store.Transaction(func(tx *state.Store) error {
		entry.MarkTargetDeleted()
		if err := tx.SaveEntry(*entry); err != nil {
			return err
		}
		a.Phase, a.Error = model.PhaseDeleted, ""
		return tx.SaveAction(a)
	})
}
