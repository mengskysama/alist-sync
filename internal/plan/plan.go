package plan

import (
	"fmt"
	"log/slog"
	"slices"
	"time"

	"alist-sync/internal/config"
	"alist-sync/internal/model"
	"alist-sync/internal/scan"
	"alist-sync/internal/state"
)

type CopyOp struct {
	Rel      string
	Reason   string
	Source   model.Object
	Inflight *model.InflightCopy
}

type DeleteOp struct {
	Rel   string
	Entry model.Entry
}

type Plan struct {
	Mkdirs  []string
	Copies  []CopyOp
	Deletes []DeleteOp
}

func Build(s *state.Store, j config.Job, js model.JobState, inv scan.Inventory, entries map[string]model.Entry, r *model.Run, preview bool) (*Plan, error) {
	inflight, err := s.InflightCopies(j.ID, js.Mapping)
	if err != nil {
		return nil, err
	}

	p := &Plan{}
	scanTime := *r.ScanCompletedAt
	var entryUpdates []model.Entry
	var staleInflight []string
	usedInflight := map[string]bool{}
	conflictedDirs := map[string]bool{}
	recordDirConflict := func(dir, reason string) {
		if conflictedDirs[dir] {
			return
		}
		conflictedDirs[dir] = true
		r.Stats.Conflicts++
		slog.Warn("conflict", "job", j.ID, "path", dir, "reason", reason)
	}

	// Pass 1: plan copies, resumes, and empty directories in path order.
	sourcePaths := sortedKeys(inv.Source)
	for _, rel := range sourcePaths {
		item := inv.Source[rel]
		if !item.Selected {
			continue
		}
		base, hasBase := entries[rel]
		if hasBase && base.ClearMissing() {
			entries[rel] = base
			entryUpdates = append(entryUpdates, base)
		}

		if anc, ok := conflictingAncestor(rel, inv.Target); ok {
			recordDirConflict(anc, "file/directory type mismatch")
			continue
		}
		dst, hasDst := inv.Target[rel]
		if hasDst && dst.Object.IsDir != item.Object.IsDir {
			if item.Object.IsDir {
				recordDirConflict(rel, "file/directory type mismatch")
			} else {
				r.Stats.Conflicts++
				slog.Warn("conflict", "job", j.ID, "path", rel, "reason", "file/directory type mismatch")
			}
			continue
		}
		if item.Object.IsDir {
			if dst == (model.ScanEntry{}) && item.EmptyDir {
				p.Mkdirs = append(p.Mkdirs, rel)
				r.Stats.MkdirPlanned++
			}
			continue
		}

		if ic, ok := inflight[rel]; ok {
			usedInflight[rel] = true
			p.Copies = append(p.Copies, CopyOp{Rel: rel, Reason: "resume", Source: ic.Source, Inflight: &ic})
			r.Stats.CopyPlanned++
			continue
		}
		if j.MinAge > 0 && scanTime.Sub(item.Object.Modified) < j.MinAge.Value() {
			r.Stats.Skipped++
			slog.Debug("skipped recent file", "job", j.ID, "path", rel, "modified", item.Object.Modified, "min_age", j.MinAge.Value())
			continue
		}
		if hasBase && !base.TargetDeleted && hasDst &&
			sourceUnchanged(item.Object, base.Source, j.Compare) &&
			(j.Compare == config.CompareMtime || dst.Object.Size == base.Source.Size) {
			r.Stats.Skipped++
			continue
		}

		reason := "new"
		switch {
		case hasBase && !hasDst:
			reason = "missing_destination"
		case hasBase:
			reason = "changed"
		case hasDst:
			reason = "initial_rebackup"
		}
		p.Copies = append(p.Copies, CopyOp{Rel: rel, Reason: reason, Source: item.Object})
		r.Stats.CopyPlanned++
		slog.Info("planned copy", "job", j.ID, "path", rel, "reason", reason)
	}

	// Pass 2: plan deletions for previously backed-up entries missing from source.
	for _, rel := range sortedKeys(entries) {
		entry := entries[rel]
		if src, ok := inv.Source[rel]; ok && src.Selected {
			continue
		}
		if _, srcPresent := inv.Source[rel]; srcPresent || !j.Selected(rel) || entry.TargetDeleted || j.DeletePolicy.Mode == config.DeleteKeep {
			if entry.ClearMissing() {
				entryUpdates = append(entryUpdates, entry)
			}
			continue
		}

		if anc, ok := conflictingAncestor(rel, inv.Target); ok {
			recordDirConflict(anc, "file/directory type mismatch")
			continue
		}
		if dst, hasDst := inv.Target[rel]; hasDst && dst.Object.IsDir {
			r.Stats.Conflicts++
			slog.Warn("conflict", "job", j.ID, "path", rel, "reason", "missing source has directory at destination")
			continue
		}

		if entry.PolicyVersion != js.PolicyVersion {
			entry.ClearMissing()
		}
		if entry.MissingSince == nil {
			since := scanTime
			entry.MissingSince = &since
		}
		entry.PolicyVersion = js.PolicyVersion
		due := *entry.MissingSince
		if j.DeletePolicy.Mode == config.DeleteDelayed {
			due = due.Add(time.Duration(j.DeletePolicy.DelayDays) * 24 * time.Hour)
		}
		entry.DeleteDueAt = &due
		entryUpdates = append(entryUpdates, entry)

		if !due.After(scanTime) {
			p.Deletes = append(p.Deletes, DeleteOp{Rel: rel, Entry: entry})
			r.Stats.DeletePlanned++
			slog.Info("planned deletion", "job", j.ID, "path", rel, "due", due)
		} else {
			r.Stats.DeleteWaiting++
		}
	}

	// Drop inflight records whose source file is no longer selected or turned into a directory.
	for rel := range inflight {
		if !usedInflight[rel] {
			staleInflight = append(staleInflight, rel)
		}
	}

	completed := time.Now().UTC()
	r.PlanCompletedAt = &completed
	if preview {
		r.State = model.RunPreview
		if err := s.SaveRun(*r); err != nil {
			return nil, fmt.Errorf("save preview run: %w", err)
		}
		return p, nil
	}

	err = s.Transaction(func(tx *state.Store) error {
		for _, e := range entryUpdates {
			if err := tx.SaveEntry(e); err != nil {
				return err
			}
		}
		for _, rel := range staleInflight {
			if err := tx.DeleteInflightCopy(j.ID, js.Mapping, rel); err != nil {
				return err
			}
		}
		return tx.SaveRun(*r)
	})
	if err != nil {
		return nil, fmt.Errorf("commit plan: %w", err)
	}
	return p, nil
}

func sourceUnchanged(current, saved model.Object, mode string) bool {
	if current.Modified.IsZero() || saved.Modified.IsZero() {
		return false
	}
	return current.Modified.Equal(saved.Modified) && (mode == config.CompareMtime || current.Size == saved.Size)
}

func conflictingAncestor(rel string, target map[string]model.ScanEntry) (string, bool) {
	for i := range len(rel) {
		if rel[i] != '/' {
			continue
		}
		anc := rel[:i]
		if dst, ok := target[anc]; ok && !dst.Object.IsDir {
			return anc, true
		}
	}
	return "", false
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
