package app

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"alist-sync/internal/alist"
	"alist-sync/internal/config"
	"alist-sync/internal/model"
	"alist-sync/internal/state"
)

// Schedule runs enabled jobs serially according to each job's cron expression in local time.
func Schedule(ctx context.Context, jobID string, cfg *config.Config, s *state.Store, report func(*model.Run)) error {
	return scheduleWith(ctx, jobID, cfg, s, report, time.Now, alist.Wait)
}

func scheduleWith(
	ctx context.Context,
	jobID string,
	cfg *config.Config,
	s *state.Store,
	report func(*model.Run),
	now func() time.Time,
	wait func(context.Context, time.Duration) error,
) error {
	if err := s.FailInterruptedRuns(); err != nil {
		return err
	}
	if err := Disable(s, cfg); err != nil {
		return err
	}

	type scheduledJob struct {
		job  config.Job
		cron config.Cron
		next time.Time
	}

	start := now()
	var jobs []scheduledJob
	for _, j := range cfg.Jobs {
		if !j.Enabled || (jobID != "" && j.ID != jobID) {
			continue
		}
		c, err := config.ParseCron(j.Cron)
		if err != nil {
			return fmt.Errorf("job %s: %w", j.ID, err)
		}
		nextRun := c.Next(start)
		slog.Info("job scheduled", "job", j.ID, "cron", j.Cron, "next_run", nextRun.Format(time.RFC3339))
		jobs = append(jobs, scheduledJob{job: j, cron: c, next: nextRun})
	}
	if len(jobs) == 0 {
		slog.Warn("no enabled jobs scheduled; waiting for shutdown signal")
		<-ctx.Done()
		return ctx.Err()
	}

	client := alist.New(cfg.Alist)
	for {
		soonest := jobs[0].next
		for _, item := range jobs[1:] {
			if item.next.Before(soonest) {
				soonest = item.next
			}
		}
		if d := soonest.Sub(now()); d > 0 {
			if err := wait(ctx, d); err != nil {
				return err
			}
		}

		for i := range jobs {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if now().Before(jobs[i].next) {
				continue
			}
			j := jobs[i].job
			r, err := Run(ctx, cfg, j, client, s)
			if r != nil && report != nil {
				report(r)
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err != nil {
				slog.Error("scheduled run failed", "job", j.ID, "error", err)
			}
			jobs[i].next = jobs[i].cron.Next(now())
			slog.Info("job next run scheduled", "job", j.ID, "cron", j.Cron, "next_run", jobs[i].next.Format(time.RFC3339))
		}
	}
}
