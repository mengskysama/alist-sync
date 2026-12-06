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

func (p *runProgress) recordMkdir(ctx context.Context, rel string, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if err != nil {
		if p.firstErr == nil {
			p.firstErr = err
		}
		if ctx.Err() == nil && !alist.IsUnauthorized(err) {
			p.run.Stats.Failed++
		}
		slog.Error("mkdir failed", "job", p.jobID, "path", rel, "error", err)
	} else {
		p.run.Stats.MkdirSucceeded++
		slog.Info("mkdir succeeded", "job", p.jobID, "path", rel)
	}
	if saveErr := p.store.SaveRun(*p.run); saveErr != nil && p.firstErr == nil {
		p.firstErr = saveErr
	}
}

func (p *runProgress) recordCopy(ctx context.Context, rel string, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.runningFiles--
	if err == nil {
		p.completedFiles++
		p.run.Stats.Copied++
		slog.Info("copy finished", "job", p.jobID, "path", rel, "copied", p.run.Stats.Copied)
	} else {
		if p.firstErr == nil {
			p.firstErr = err
		}
		if ctx.Err() == nil && !alist.IsUnauthorized(err) {
			p.failedFiles++
			p.run.Stats.Failed++
		}
		slog.Error("copy failed", "job", p.jobID, "path", rel, "error", err)
	}
	if saveErr := p.store.SaveRun(*p.run); saveErr != nil && p.firstErr == nil {
		p.firstErr = saveErr
	}
	p.logLocked("file_finished")
}

func (p *runProgress) recordDelete(ctx context.Context, rel string, deleted, conflict bool, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	switch {
	case conflict:
		p.run.Stats.Conflicts++
		slog.Warn("conflict", "job", p.jobID, "path", rel, "reason", err)
	case err != nil:
		if p.firstErr == nil {
			p.firstErr = err
		}
		if ctx.Err() == nil && !alist.IsUnauthorized(err) {
			p.run.Stats.Failed++
		}
		slog.Error("delete failed", "job", p.jobID, "path", rel, "error", err)
	case deleted:
		p.run.Stats.Deleted++
		slog.Info("delete finished", "job", p.jobID, "path", rel, "deleted", p.run.Stats.Deleted)
	}
	if saveErr := p.store.SaveRun(*p.run); saveErr != nil && p.firstErr == nil {
		p.firstErr = saveErr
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
