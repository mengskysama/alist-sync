package plan

import (
	"log/slog"
	"time"

	"alist-sync/internal/config"
	"alist-sync/internal/model"
)

func (p *planner) resolveSourceReturn(entry *model.Entry, a *model.Action, dst *model.ScanEntry) (bool, error) {
	if a.IsPendingDeletion() {
		return true, p.cancel(a)
	}
	resolved, err := p.reconcileDeletion(entry, a, dst)
	if err == nil && !resolved {
		p.run.Stats.Uncertain++
		slog.Warn("unresolved delete blocks copy", "path", a.Rel)
	}
	return resolved, err
}

func (p *planner) reconcileDeletion(entry *model.Entry, a *model.Action, dst *model.ScanEntry) (bool, error) {
	if entry == nil || dst != nil {
		return false, nil
	}
	root, err := p.tx.Scan(p.run.ID, model.SideTarget, "")
	if err != nil || root == nil || !root.Object.IsDir {
		return false, err
	}
	entry.MarkTargetDeleted()
	a.Phase, a.Error = model.PhaseDeleted, ""
	if err := p.saveEntry(*entry); err != nil {
		return false, err
	}
	if !p.preview {
		p.run.Stats.Deleted++
	}
	return true, p.saveAction(a)
}

func (p *planner) planMissingSource(entry model.Entry) error {
	src, err := p.tx.Scan(p.run.ID, model.SideSource, entry.Rel)
	if err != nil || (src != nil && src.Selected) {
		return err
	}
	a, err := p.tx.Active(p.job.ID, p.jobState.Mapping, entry.Rel)
	if err != nil {
		return err
	}
	deleteWaiting := a.IsPendingDeletion()
	deleteUnresolved := a != nil && a.Kind == model.ActionDelete && !deleteWaiting
	if src != nil || !p.job.Selected(entry.Rel) || entry.TargetDeleted || (p.job.DeletePolicy.Mode == config.DeleteKeep && !deleteUnresolved) {
		if deleteWaiting {
			if err := p.cancel(a); err != nil {
				return err
			}
		}
		return p.clearMissing(&entry)
	}
	if a != nil && a.Kind != model.ActionDelete {
		p.run.Stats.Uncertain++
		slog.Warn("unfinished copy blocks missing-source deletion", "path", entry.Rel)
		return nil
	}

	dst, err := p.tx.Scan(p.run.ID, model.SideTarget, entry.Rel)
	if err != nil {
		return err
	}
	if deleteUnresolved {
		done, err := p.reconcileDeletion(&entry, a, dst)
		if err != nil || done {
			return err
		}
	}
	if dst != nil && entry.TargetPending && !entry.BindTarget(dst.Object) {
		p.conflict(entry.Rel, "unobserved destination does not match completed copy size")
		return nil
	}
	if dst != nil && !dst.Object.SameTarget(entry.Target) {
		if a != nil {
			a.Phase = model.PhaseConflict
			if err := p.saveAction(a); err != nil {
				return err
			}
		}
		p.conflict(entry.Rel, "missing source has modified destination")
		return nil
	}
	if deleteUnresolved {
		p.run.Stats.Uncertain++
		return nil
	}
	return p.scheduleDeletion(entry, a)
}

func (p *planner) scheduleDeletion(entry model.Entry, a *model.Action) error {
	version := p.jobState.PolicyVersion
	if entry.PolicyVersion != version {
		entry.ClearMissing()
		if err := p.cancel(a); err != nil {
			return err
		}
		a = nil
	}
	if entry.MissingSince == nil {
		since := p.scanTime
		entry.MissingSince = &since
	}
	entry.PolicyVersion = version
	due := *entry.MissingSince
	if p.job.DeletePolicy.Mode == config.DeleteDelayed {
		due = due.Add(time.Duration(p.job.DeletePolicy.DelayDays) * 24 * time.Hour)
	}
	entry.DeleteDueAt = &due
	if a == nil {
		a = p.newAction(entry.Rel, model.ActionDelete, "source_missing")
		a.OldTarget = &entry.Target
	}
	a.PolicyVersion = version
	a.RunID = p.run.ID
	a.Phase = model.PhaseDeleteWait
	if !due.After(p.scanTime) {
		a.Phase = model.PhaseDeleteReady
		p.run.Stats.DeletePlanned++
	} else {
		p.run.Stats.DeleteWaiting++
	}
	slog.Info("planned deletion", "job", p.job.ID, "path", entry.Rel, "due", due, "phase", a.Phase)
	if err := p.saveEntry(entry); err != nil {
		return err
	}
	return p.saveAction(a)
}
