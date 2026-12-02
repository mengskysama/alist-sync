package execute

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"alist-sync/internal/alist"
	"alist-sync/internal/model"
	"alist-sync/internal/state"
)

// runProgress serializes updates to the run record and copy counters across workers.
type runProgress struct {
	mu             sync.Mutex
	store          *state.Store
	jobID          string
	run            *model.Run
	totalFiles     int
	completedFiles int
	failedFiles    int
	runningFiles   int
	firstErr       error
}

func (p *runProgress) startCopy() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.runningFiles++
	p.logLocked("file_started")
}

func (p *runProgress) record(ctx context.Context, a model.Action, err error, copyStarted bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if copyStarted {
		p.runningFiles--
	}
	stats := &p.run.Stats
	if a.Kind == model.ActionCopy {
		if err == nil && a.Phase == model.PhaseSucceeded {
			p.completedFiles++
			stats.Copied++
		} else if err != nil && ctx.Err() == nil && !alist.IsUnauthorized(err) {
			p.failedFiles++
		}
	}
	if err != nil {
		if p.firstErr == nil {
			p.firstErr = err
		}
		slog.Error("operation stopped", "job", p.jobID, "path", a.Rel, "phase", a.Phase, "error", err)
	}
	switch a.Phase {
	case model.PhaseSucceeded:
		if a.Kind == model.ActionMkdir {
			stats.MkdirSucceeded++
		}
	case model.PhaseDeleted:
		stats.Deleted++
	case model.PhaseConflict:
		stats.Conflicts++
	case model.PhaseUncertain:
		stats.Uncertain++
	case model.PhaseFailed:
		stats.Failed++
	}

	slog.Info("operation finished", "job", p.jobID, "path", a.Rel, "phase", a.Phase, "copied", stats.Copied, "deleted", stats.Deleted)
	if saveErr := p.store.SaveRun(*p.run); saveErr != nil && p.firstErr == nil {
		p.firstErr = saveErr
	}
	if a.Kind == model.ActionCopy {
		p.logLocked("file_finished")
	}
}

func (p *runProgress) logPeriodically(stop <-chan struct{}, done chan<- struct{}) {
	defer close(done)
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			p.log("interval")
		}
	}
}

func (p *runProgress) log(event string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.logLocked(event)
}

func (p *runProgress) logLocked(event string) {
	remaining := max(0, p.totalFiles-p.completedFiles-p.failedFiles)
	slog.Info("copy progress",
		"job", p.jobID,
		"run", p.run.ID,
		"event", event,
		"source_files", p.run.Stats.Files,
		"total_files", p.totalFiles,
		"completed_files", p.completedFiles,
		"failed_files", p.failedFiles,
		"remaining_files", remaining,
		"running_files", p.runningFiles,
		"queued_files", max(0, remaining-p.runningFiles),
		"skipped_files", p.run.Stats.Skipped,
	)
}
