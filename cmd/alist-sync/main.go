package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"alist-sync/internal/alist"
	"alist-sync/internal/app"
	"alist-sync/internal/config"
	"alist-sync/internal/model"
	"alist-sync/internal/state"
	"github.com/gofrs/flock"
)

var version = "dev"

type cliArgs struct {
	command    string
	configFile string
	jobID      string
	debug      bool
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		slog.Error("alist-sync stopped", "error", err)
		// Exit code 2 signals conflicts or uncertain operations that need manual review.
		var attention interface{ NeedsAttention() bool }
		if errors.As(err, &attention) {
			os.Exit(2)
		}
		os.Exit(1)
	}
}

func run(args []string) error {
	cli, err := parseCLI(args)
	if err != nil {
		return err
	}
	if cli.command == "version" {
		_, err := fmt.Fprintln(os.Stdout, version)
		return err
	}

	level := slog.LevelInfo
	if cli.debug {
		level = slog.LevelDebug
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: level})))

	cfg, err := config.Load(cli.configFile)
	if err != nil {
		return fmt.Errorf("configuration: %w", err)
	}
	jobs, err := selectJobs(cfg, cli.jobID)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	output := json.NewEncoder(os.Stderr)
	if cli.command == "check" || cli.command == "status" {
		output.SetIndent("", "  ")
	}

	switch cli.command {
	case "check":
		return runCheck(ctx, cfg, jobs, output)
	case "status":
		return runStatus(cfg, cli.jobID, output)
	case "run":
		return runScheduled(ctx, cli.jobID, cfg, output)
	case "dry_run":
		return runJobs(ctx, cfg, jobs, true, output)
	case "run_once":
		return runJobs(ctx, cfg, jobs, false, output)
	default:
		return fmt.Errorf("unknown command %q", cli.command)
	}
}

func parseCLI(args []string) (cliArgs, error) {
	if len(args) < 1 {
		return cliArgs{}, fmt.Errorf("usage: alist-sync <check|dry_run|run|run_once|status|version> --config config.yaml [--job ID] [--debug]")
	}
	command := args[0]
	switch command {
	case "check", "dry_run", "run", "run_once", "status", "version":
	default:
		return cliArgs{}, fmt.Errorf("unknown command %q", command)
	}

	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	configFile := flags.String("config", "config.yaml", "YAML configuration")
	jobID := flags.String("job", "", "job ID; omitted means all enabled jobs")
	debug := flags.Bool("debug", false, "verbose logging")
	if err := flags.Parse(args[1:]); err != nil {
		return cliArgs{}, err
	}
	if flags.NArg() != 0 {
		return cliArgs{}, fmt.Errorf("unexpected positional arguments")
	}
	return cliArgs{
		command:    command,
		configFile: *configFile,
		jobID:      *jobID,
		debug:      *debug,
	}, nil
}

func selectJobs(cfg *config.Config, jobID string) ([]config.Job, error) {
	var jobs []config.Job
	found := jobID == ""
	for _, j := range cfg.Jobs {
		if j.ID == jobID {
			found = true
		}
		if j.Enabled && (jobID == "" || j.ID == jobID) {
			jobs = append(jobs, j)
		}
	}
	if !found {
		return nil, fmt.Errorf("unknown job %q", jobID)
	}
	return jobs, nil
}

func openLockedStore(dbPath string) (*state.Store, func(), error) {
	if err := os.MkdirAll(filepath.Dir(dbPath), 0700); err != nil {
		return nil, nil, err
	}
	lock := flock.New(dbPath + ".lock")
	ok, err := lock.TryLock()
	if err != nil {
		return nil, nil, err
	}
	if !ok {
		return nil, nil, fmt.Errorf("another alist-sync process owns this state database")
	}
	s, err := state.Open(dbPath)
	if err != nil {
		_ = lock.Unlock()
		return nil, nil, err
	}
	// The process owns the database lock here, so inventories left by an interrupted run are stale.
	if err = s.ClearScans(); err != nil {
		_ = s.Close()
		_ = lock.Unlock()
		return nil, nil, fmt.Errorf("clear stale scan inventories: %w", err)
	}
	cleanup := func() {
		_ = s.Close()
		_ = lock.Unlock()
	}
	return s, cleanup, nil
}

func runCheck(ctx context.Context, cfg *config.Config, jobs []config.Job, output *json.Encoder) error {
	if len(jobs) == 0 {
		return fmt.Errorf("no enabled jobs selected")
	}
	client := alist.New(cfg.Alist)
	for _, j := range jobs {
		if err := app.Check(ctx, cfg, j, client); err != nil {
			return err
		}
	}
	return output.Encode(map[string]any{"ok": true, "jobs": len(jobs)})
}

func runStatus(cfg *config.Config, jobID string, output *json.Encoder) error {
	s, err := state.Open(cfg.State.Database)
	if err != nil {
		return err
	}
	defer s.Close()

	runs, err := s.LatestRuns(jobID)
	if err != nil {
		return err
	}
	pending, err := s.Pending(jobID)
	if err != nil {
		return err
	}
	return output.Encode(map[string]any{"runs": runs, "pending_actions": pending, "pending_limit": 200})
}

func runScheduled(ctx context.Context, jobID string, cfg *config.Config, output *json.Encoder) error {
	s, closeStore, err := openLockedStore(cfg.State.Database)
	if err != nil {
		return err
	}
	defer closeStore()

	return app.Schedule(ctx, jobID, cfg, s, func(r *model.Run) {
		if err := output.Encode(r); err != nil {
			slog.Error("write result", "error", err)
		}
	})
}

func runJobs(ctx context.Context, cfg *config.Config, jobs []config.Job, preview bool, output *json.Encoder) error {
	s, closeStore, err := openLockedStore(cfg.State.Database)
	if err != nil {
		return err
	}
	defer closeStore()

	if !preview {
		if err := app.Disable(s, cfg); err != nil {
			return err
		}
	}
	if len(jobs) == 0 {
		return fmt.Errorf("no enabled jobs selected")
	}

	client := alist.New(cfg.Alist)
	var allErrors []error
	for _, j := range jobs {
		var (
			r   *model.Run
			err error
		)
		if preview {
			r, err = app.DryRun(ctx, cfg, j, client, s)
		} else {
			r, err = app.Run(ctx, cfg, j, client, s)
		}
		if r != nil {
			if e := output.Encode(r); e != nil {
				return e
			}
		}
		if err != nil {
			allErrors = append(allErrors, err)
		}
		if ctx.Err() != nil {
			break
		}
	}
	return errors.Join(allErrors...)
}
