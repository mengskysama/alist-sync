package app

import (
	"context"
	"log/slog"
	"time"

	"alist-sync/internal/alist"
	"alist-sync/internal/config"
	"alist-sync/internal/model"
	"alist-sync/internal/state"
)

// Schedule runs enabled jobs serially according to each job's interval.
func Schedule(ctx context.Context, jobID string, cfg *config.Config, s *state.Store, report func(*model.Run)) error {
	if err := Disable(s, cfg); err != nil {
		return err
	}

	var jobs []config.Job
	for _, j := range cfg.Jobs {
		if j.Enabled && (jobID == "" || j.ID == jobID) {
			jobs = append(jobs, j)
		}
	}
	if len(jobs) == 0 {
		<-ctx.Done()
		return ctx.Err()
	}

	client := alist.New(cfg.Alist)
	next := make(map[string]time.Time, len(jobs))
	for {
		now := time.Now()
		var soonest time.Time
		for _, j := range jobs {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if due := next[j.ID]; now.Before(due) {
				if soonest.IsZero() || due.Before(soonest) {
					soonest = due
				}
				continue
			}
			r, err := Run(ctx, cfg, j, client, s)
			if r != nil && report != nil {
				report(r)
			}
			if err != nil && ctx.Err() == nil {
				slog.Error("scheduled run failed", "job", j.ID, "error", err)
			}
			due := time.Now().Add(j.Interval.Value())
			next[j.ID] = due
			if soonest.IsZero() || due.Before(soonest) {
				soonest = due
			}
		}

		wait := time.Until(soonest)
		if wait <= 0 {
			continue
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
