package plan

import (
	"fmt"
	"log/slog"
	"time"

	"alist-sync/internal/config"
	"alist-sync/internal/model"
	"alist-sync/internal/state"
)

type planner struct {
	tx       *state.Store
	job      config.Job
	jobState model.JobState
	run      *model.Run
	scanTime time.Time
	preview  bool
}

func Build(s *state.Store, j config.Job, js model.JobState, r *model.Run, preview bool) error {
	return s.Transaction(func(tx *state.Store) error {
		p := planner{tx: tx, job: j, jobState: js, run: r, scanTime: *r.ScanCompletedAt, preview: preview}
		if err := tx.ForEachScan(r.ID, model.SideSource, p.planSource); err != nil {
			return err
		}
		if err := tx.ForEachEntry(j.ID, js.Mapping, p.planMissingSource); err != nil {
			return err
		}
		if err := tx.ForEachActiveAction(j.ID, js.Mapping, p.reviewPendingAction); err != nil {
			return err
		}

		completed := time.Now().UTC()
		r.PlanCompletedAt = &completed
		r.State = model.RunReady
		if preview {
			r.State = model.RunPreview
		}
		if err := tx.SaveRun(*r); err != nil {
			return fmt.Errorf("commit full plan: %w", err)
		}
		return nil
	})
}

func (p *planner) newAction(rel string, kind model.ActionKind, reason string) *model.Action {
	return &model.Action{
		ID: model.ID(), JobID: p.job.ID, Mapping: p.jobState.Mapping, RunID: p.run.ID,
		Kind: kind, Rel: rel, Reason: reason, Phase: model.PhasePlanned, PolicyVersion: p.jobState.PolicyVersion,
		CreatedAt: time.Now().UTC(),
	}
}

func (p *planner) saveAction(a *model.Action) error {
	if p.preview {
		return nil
	}
	return p.tx.SaveAction(a)
}

func (p *planner) saveEntry(entry model.Entry) error {
	if p.preview {
		return nil
	}
	return p.tx.SaveEntry(entry)
}

func (p *planner) cancel(a *model.Action) error {
	if a == nil {
		return nil
	}
	a.Phase = model.PhaseCanceled
	return p.saveAction(a)
}

func (p *planner) clearMissing(entry *model.Entry) error {
	if entry == nil || !entry.ClearMissing() {
		return nil
	}
	return p.saveEntry(*entry)
}

func (p *planner) conflict(rel, reason string) {
	p.run.Stats.Conflicts++
	slog.Warn("conflict", "job", p.job.ID, "path", rel, "reason", reason)
}

func (p *planner) reviewPendingAction(a model.Action) error {
	if a.RunID == p.run.ID {
		return nil
	}
	if a.Kind == model.ActionMkdir {
		src, err := p.tx.Scan(p.run.ID, model.SideSource, a.Rel)
		if err != nil || (src != nil && src.Selected) {
			return err
		}
		return p.cancel(&a)
	}
	if !p.job.Selected(a.Rel) {
		return p.cancelExcludedAction(&a)
	}
	if a.Kind != model.ActionCopy {
		return nil
	}
	src, err := p.tx.Scan(p.run.ID, model.SideSource, a.Rel)
	if err != nil || (src != nil && src.Selected) {
		return err
	}
	entry, err := p.tx.Entry(p.job.ID, p.jobState.Mapping, a.Rel)
	if err != nil {
		return err
	}
	if entry == nil {
		p.run.Stats.Uncertain++
		slog.Warn("unfinished copy outside current inventory needs reconciliation", "job", p.job.ID, "path", a.Rel, "phase", a.Phase)
	}
	return nil
}

func (p *planner) cancelExcludedAction(a *model.Action) error {
	if a.TaskID == "" {
		if a.Phase != model.PhasePlanned && a.Phase != model.PhaseRetryWait {
			return nil
		}
	} else {
		// Submitted tasks retain their provenance until a terminal outcome is known.
		record, err := p.tx.Task(p.jobState.Instance, a.TaskID)
		if err != nil {
			return err
		}
		if record == nil || !record.State.Terminal() {
			return nil
		}
	}
	a.Error = "excluded by current selection"
	return p.cancel(a)
}
