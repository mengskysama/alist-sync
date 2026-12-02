package plan

import (
	"log/slog"

	"alist-sync/internal/config"
	"alist-sync/internal/model"
)

func (p *planner) planSource(item model.ScanEntry) error {
	if !item.Selected {
		return nil
	}
	base, err := p.tx.Entry(p.job.ID, p.jobState.Mapping, item.Rel)
	if err != nil {
		return err
	}
	active, err := p.tx.Active(p.job.ID, p.jobState.Mapping, item.Rel)
	if err != nil {
		return err
	}
	dst, err := p.tx.Scan(p.run.ID, model.SideTarget, item.Rel)
	if err != nil {
		return err
	}
	if active != nil && active.Kind == model.ActionDelete {
		resolved, err := p.resolveSourceReturn(base, active, dst)
		if err != nil || !resolved {
			return err
		}
		active = nil
	}
	if err := p.clearMissing(base); err != nil {
		return err
	}
	if base != nil && !base.TargetDeleted && dst != nil && base.BindTarget(dst.Object) {
		if err := p.saveEntry(*base); err != nil {
			return err
		}
	}

	if active != nil {
		handled, err := p.resumeSourceAction(active, item, dst)
		if err != nil || handled {
			return err
		}
	}
	if dst != nil && dst.Object.IsDir != item.Object.IsDir {
		p.conflict(item.Rel, "file/directory type mismatch")
		return nil
	}
	if !item.Object.IsDir {
		return p.planCopy(item, base, dst)
	}
	if dst != nil || !item.EmptyDir {
		return nil
	}
	p.run.Stats.MkdirPlanned++
	return p.saveAction(p.newAction(item.Rel, model.ActionMkdir, "empty_directory"))
}

// An action that was queued, blocked, or reported as a conflict handles the path for this round.
func (p *planner) resumeSourceAction(a *model.Action, item model.ScanEntry, dst *model.ScanEntry) (bool, error) {
	if a.Kind == model.ActionMkdir {
		return p.resumeMkdir(a, item, dst)
	}
	if a.Kind == model.ActionCopy {
		notSubmitted := a.Phase == model.PhasePlanned && a.TaskID == ""
		if notSubmitted || a.Phase == model.PhaseRetryWait {
			if item.Object.IsDir {
				return false, p.cancel(a)
			}
			a.Source = item.Object
		}
		needsReconciliation := a.Phase == model.PhaseUncertain || a.Phase == model.PhaseSubmitting
		if needsReconciliation && (p.preview || a.TaskID == "") {
			p.run.Stats.Uncertain++
			slog.Warn("copy needs reconciliation", "path", item.Rel, "phase", a.Phase)
			return true, nil
		}
	}
	return true, p.queueExistingAction(a)
}

func (p *planner) resumeMkdir(a *model.Action, item model.ScanEntry, dst *model.ScanEntry) (bool, error) {
	switch {
	case dst != nil && dst.Object.IsDir:
		a.Phase, a.Error = model.PhaseSucceeded, ""
		if err := p.saveAction(a); err != nil {
			return true, err
		}
		if !p.preview {
			p.run.Stats.MkdirSucceeded++
		}
		return false, nil
	case item.Object.IsDir && dst != nil:
		const reason = "file/directory type mismatch"
		p.conflict(item.Rel, reason)
		a.Phase, a.Error = model.PhaseConflict, reason
		return true, p.saveAction(a)
	case !item.Object.IsDir && dst == nil && a.Phase == model.PhaseUncertain:
		p.run.Stats.Uncertain++
		slog.Warn("unresolved mkdir blocks copy", "path", item.Rel)
		return true, nil
	case !item.EmptyDir:
		return false, p.cancel(a)
	default:
		// The complete scan still shows a missing empty directory. Mkdir is idempotent.
		a.Phase, a.Error = model.PhasePlanned, ""
		return true, p.queueExistingAction(a)
	}
}

func (p *planner) queueExistingAction(a *model.Action) error {
	a.RunID = p.run.ID
	if a.Kind == model.ActionMkdir {
		p.run.Stats.MkdirPlanned++
	} else {
		p.run.Stats.CopyPlanned++
	}
	return p.saveAction(a)
}

func (p *planner) planCopy(item model.ScanEntry, base *model.Entry, dst *model.ScanEntry) error {
	if base != nil && base.TargetDeleted && dst != nil {
		p.conflict(item.Rel, "unexpected file at previously deleted destination")
		return nil
	}
	forceCopy := base != nil && base.TargetPending && dst != nil
	if !forceCopy && base != nil && dst != nil && !dst.Object.SameTarget(base.Target) {
		p.conflict(item.Rel, "destination identity or metadata changed")
		return nil
	}
	if !forceCopy && base != nil && dst != nil && sourceUnchanged(item.Object, base.Source, p.job.Compare) {
		p.run.Stats.Skipped++
		return nil
	}
	if dst != nil && dst.Object.ID == "" {
		p.conflict(item.Rel, "destination has no object ID")
		return nil
	}
	reason := "new"
	switch {
	case base != nil && dst == nil:
		reason = "missing_destination"
	case base != nil:
		reason = "changed"
	case dst != nil:
		reason = "initial_rebackup"
	}
	a := p.newAction(item.Rel, model.ActionCopy, reason)
	a.Source = item.Object
	if dst != nil {
		a.OldTarget = &dst.Object
	}
	p.run.Stats.CopyPlanned++
	slog.Info("planned copy", "job", p.job.ID, "path", item.Rel, "reason", reason)
	return p.saveAction(a)
}

func sourceUnchanged(current, saved model.Object, mode string) bool {
	if current.Modified.IsZero() || saved.Modified.IsZero() {
		return false
	}
	return current.Modified.Equal(saved.Modified) && (mode == config.CompareMtime || current.Size == saved.Size)
}
