package app

import (
	"context"
	"errors"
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
			Interval:     config.Duration(time.Hour),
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
			Interval:     config.Duration(time.Hour),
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
			Interval:     config.Duration(time.Hour),
			DeletePolicy: config.DeletePolicy{Mode: config.DeleteKeep},
			PollInterval: config.Duration(time.Millisecond),
			MaxAttempts:  1,
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	reported := make(chan *model.Run, 1)
	done := make(chan error, 1)
	go func() {
		done <- Schedule(ctx, "target-job", cfg, s, func(r *model.Run) {
			reported <- r
			cancel()
		})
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
	if disabled, err := s.Job("disabled-job"); err != nil || disabled == nil {
		t.Fatalf("disabled job state was not persisted on startup: %+v, %v", disabled, err)
	}
}
