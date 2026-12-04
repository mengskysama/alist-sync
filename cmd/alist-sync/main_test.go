package main

import (
	"errors"
	"testing"

	"alist-sync/internal/alist"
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
	for _, err := range []error{
		&model.AttentionError{Err: errors.New("conflict")},
		&alist.UncertainError{Err: errors.New("timeout")},
	} {
		var attention interface{ NeedsAttention() bool }
		if !errors.As(err, &attention) || !attention.NeedsAttention() {
			t.Fatalf("%T does not satisfy NeedsAttention()", err)
		}
	}
}
