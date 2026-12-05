package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"path/filepath"
	"testing"
	"time"

	"alist-sync/internal/config"
	"alist-sync/internal/model"
)

func TestParseCLI(t *testing.T) {
	got, err := parseCLI([]string{"dry_run", "--config", "my.yaml", "--job", "photos", "--debug"})
	if err != nil {
		t.Fatal(err)
	}
	want := cliArgs{command: "dry_run", configFile: "my.yaml", jobID: "photos", debug: true}
	if got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}

	ver, err := parseCLI([]string{"version"})
	if err != nil || ver.command != "version" {
		t.Fatalf("parseCLI version: got %+v, err=%v", ver, err)
	}

	for _, bad := range [][]string{
		nil,
		{"unknown"},
		{"plan"},
		{"dry_run", "extra-arg"},
		{"run", "--bad-flag"},
	} {
		if _, err := parseCLI(bad); err == nil {
			t.Errorf("parseCLI(%v) succeeded, want error", bad)
		}
	}
}

func TestSelectJobs(t *testing.T) {
	cfg := &config.Config{
		Jobs: []config.Job{
			{ID: "a", Enabled: true},
			{ID: "b", Enabled: false},
			{ID: "c", Enabled: true},
		},
	}

	all, err := selectJobs(cfg, "")
	if err != nil || len(all) != 2 || all[0].ID != "a" || all[1].ID != "c" {
		t.Fatalf("selectJobs all: got %+v, err=%v", all, err)
	}

	one, err := selectJobs(cfg, "a")
	if err != nil || len(one) != 1 || one[0].ID != "a" {
		t.Fatalf("selectJobs single: got %+v, err=%v", one, err)
	}

	disabled, err := selectJobs(cfg, "b")
	if err != nil || len(disabled) != 0 {
		t.Fatalf("selectJobs disabled: got %+v, err=%v", disabled, err)
	}

	if _, err := selectJobs(cfg, "missing"); err == nil {
		t.Fatal("expected error for unknown job ID")
	}
}

func TestNeedsAttentionErrorContract(t *testing.T) {
	err := &model.AttentionError{Err: errors.New("conflict")}
	var attention interface{ NeedsAttention() bool }
	if !errors.As(err, &attention) || !attention.NeedsAttention() {
		t.Fatalf("%T does not satisfy NeedsAttention()", err)
	}
}

func TestRunScheduledExitsCleanlyOnContextCancel(t *testing.T) {
	cfg := &config.Config{
		Version: 1,
		Alist:   config.Alist{URL: "http://127.0.0.1:5244", RequestTimeout: config.Duration(time.Second), Concurrency: 1},
		State:   config.State{Database: filepath.Join(t.TempDir(), "state.db")},
		Jobs: []config.Job{{
			ID:           "photos",
			Enabled:      true,
			Source:       config.Endpoint{Mount: "/src"},
			Destination:  config.Endpoint{Mount: "/dst"},
			Compare:      config.CompareSizeMtime,
			Cron:         config.DefaultCron,
			DeletePolicy: config.DeletePolicy{Mode: config.DeleteKeep},
			PollInterval: config.Duration(time.Second),
			MaxAttempts:  1,
		}},
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := runScheduled(ctx, "", cfg, json.NewEncoder(io.Discard)); err != nil {
		t.Fatalf("runScheduled returned %v on canceled context, want nil", err)
	}
}
