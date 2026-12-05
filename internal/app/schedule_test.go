package app

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"alist-sync/internal/config"
	"alist-sync/internal/model"
)

func TestScheduleExecutesFilteredEnabledJobsAndPersistsDisabled(t *testing.T) {
	_, cfg, s := setup(t)
	cfg.Jobs = []config.Job{
		{
			ID:           "skipped-job",
			Enabled:      true,
			Source:       config.Endpoint{Mount: "/src"},
			Destination:  config.Endpoint{Mount: "/dst", Path: "/a"},
			Compare:      config.CompareSizeMtime,
			Cron:         "0 10 * * 1",
			DeletePolicy: config.DeletePolicy{Mode: config.DeleteKeep},
			PollInterval: config.Duration(time.Millisecond),
			MaxAttempts:  1,
		},
		{
			ID:           "target-job",
			Enabled:      true,
			Source:       config.Endpoint{Mount: "/src"},
			Destination:  config.Endpoint{Mount: "/dst", Path: "/b"},
			Compare:      config.CompareSizeMtime,
			Cron:         "0 10 * * 1",
			DeletePolicy: config.DeletePolicy{Mode: config.DeleteKeep},
			PollInterval: config.Duration(time.Millisecond),
			MaxAttempts:  1,
		},
		{
			ID:           "disabled-job",
			Enabled:      false,
			Source:       config.Endpoint{Mount: "/src"},
			Destination:  config.Endpoint{Mount: "/dst", Path: "/c"},
			Compare:      config.CompareSizeMtime,
			Cron:         "0 10 * * 1",
			DeletePolicy: config.DeletePolicy{Mode: config.DeleteKeep},
			PollInterval: config.Duration(time.Millisecond),
			MaxAttempts:  1,
		},
	}

	// Seed an interrupted run from a previous crashed process.
	if err := s.SaveRun(model.Run{
		ID:        "crashed-run",
		JobID:     "target-job",
		State:     model.RunExecuting,
		StartedAt: time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC),
	}); err != nil {
		t.Fatal(err)
	}

	// Start on Saturday 2026-12-05 12:00 +08:00; next Monday 10:00 is 46h away.
	loc := time.FixedZone("CST", 8*3600)
	var mu sync.Mutex
	cur := time.Date(2026, 12, 5, 12, 0, 0, 0, loc)
	now := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return cur
	}
	var waited time.Duration
	wait := func(ctx context.Context, d time.Duration) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		mu.Lock()
		waited += d
		cur = cur.Add(d)
		mu.Unlock()
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	reported := make(chan *model.Run, 1)
	done := make(chan error, 1)
	go func() {
		done <- scheduleWith(ctx, "target-job", cfg, s, func(r *model.Run) {
			reported <- r
			cancel()
		}, now, wait)
	}()

	select {
	case r := <-reported:
		if r.JobID != "target-job" || r.State != model.RunFinished {
			t.Fatalf("unexpected reported run: %+v", r)
		}
	case err := <-done:
		t.Fatalf("scheduler exited before reporting: %v", err)
	}
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if want := 46 * time.Hour; waited != want {
		t.Fatalf("waited %v, want %v until Monday 10:00", waited, want)
	}
	if disabled, err := s.Job("disabled-job"); err != nil || disabled == nil {
		t.Fatalf("disabled job state was not persisted on startup: %+v, %v", disabled, err)
	}
	runs, err := s.LatestRuns("target-job")
	if err != nil {
		t.Fatal(err)
	}
	foundCrashed := false
	for _, r := range runs {
		if r.ID == "crashed-run" {
			foundCrashed = true
			if r.State != model.RunFailed || r.EndedAt == nil {
				t.Fatalf("interrupted run was not marked failed on startup: %+v", r)
			}
		}
	}
	if !foundCrashed {
		t.Fatalf("crashed run missing from history: %+v", runs)
	}
}
