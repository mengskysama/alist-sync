package app

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"alist-sync/internal/alist"
	"alist-sync/internal/config"
	"alist-sync/internal/model"
)

func useFixtureHandler(t *testing.T, cfg *config.Config, handler http.HandlerFunc) {
	t.Helper()
	remote := httptest.NewServer(handler)
	t.Cleanup(remote.Close)
	cfg.Alist.URL = remote.URL
}

func TestSingleFileDeletionRequiresParentAtScanAndPreflight(t *testing.T) {
	for _, when := range []string{"scan", "preflight"} {
		t.Run(when, func(t *testing.T) {
			f, cfg, s := setup(t)
			j := &cfg.Jobs[0]
			j.Source.Path = "/nested/a.jpg"
			j.DeletePolicy.Mode = "immediate"
			f.add("/src/nested", true, 0)
			f.add("/src/nested/a.jpg", false, 123)
			if _, err := runFixture(t, cfg, s, false); err != nil {
				t.Fatal(err)
			}
			f.mu.Lock()
			delete(f.nodes, "/src/nested/a.jpg")
			if when == "scan" {
				delete(f.nodes, "/src/nested")
			} else {
				srcLists := 0
				f.beforeList = func(p string) {
					if p == "/src" {
						srcLists++
						if srcLists == 2 {
							delete(f.nodes, "/src/nested")
						}
					}
				}
			}
			f.mu.Unlock()
			_, err := runFixture(t, cfg, s, false)
			if err == nil || f.removes != 0 {
				t.Fatalf("parent outage allowed deletion: removes=%d, error=%v", f.removes, err)
			}
			f.mu.Lock()
			f.beforeList = nil
			f.add("/src/nested", true, 0)
			f.mu.Unlock()
			r, err := runFixture(t, cfg, s, false)
			if err != nil || r.Stats.Deleted != 1 || f.removes != 1 {
				t.Fatalf("missing file under accessible parent: run=%+v, error=%v", r, err)
			}
		})
	}
}

func TestEmptyDirectoriesAreCreatedBeforeCopyAndReconciled(t *testing.T) {
	f, cfg, s := setup(t)
	f.add("/src/deep", true, 0)
	f.add("/src/deep/a.jpg", false, 123)
	f.add("/src/deep/empty", true, 0)
	f.add("/src/empty", true, 0)
	cfg.Alist.Concurrency = 5

	var mu sync.Mutex
	var writes []string
	useFixtureHandler(t, cfg, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/fs/mkdir", "/api/fs/copy":
			mu.Lock()
			writes = append(writes, r.URL.Path)
			first := len(writes) == 1
			mu.Unlock()
			if first && r.URL.Path == "/api/fs/mkdir" {
				f.handle(httptest.NewRecorder(), r)
				json.NewEncoder(w).Encode(map[string]any{"code": 500, "message": "mkdir outcome unavailable"})
				return
			}
		}
		f.handle(w, r)
	})

	r, err := runFixture(t, cfg, s, false)
	stats := r.Stats
	if err == nil || stats.MkdirPlanned != 2 || stats.MkdirSucceeded != 1 || stats.CopyPlanned != 1 || stats.Copied != 1 || stats.Uncertain != 1 {
		t.Fatalf("unexpected first run: %+v, %v", stats, err)
	}
	r, err = runFixture(t, cfg, s, false)
	stats = r.Stats
	if err != nil || stats.MkdirPlanned != 0 || stats.MkdirSucceeded != 1 || stats.CopyPlanned != 0 || stats.Uncertain != 0 {
		t.Fatalf("visible directory failed to reconcile: %+v, %v", stats, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(writes, []string{"/api/fs/mkdir", "/api/fs/mkdir", "/api/fs/copy"}) {
		t.Fatalf("unexpected operation order: %v", writes)
	}
}

func TestDeleteReconcilesAfterFailedVerificationWhenTargetIsReachable(t *testing.T) {
	f, cfg, s := setup(t)
	cfg.Jobs[0].DeletePolicy.Mode = "immediate"
	f.add("/src/a.jpg", false, 123)
	useFixtureHandler(t, cfg, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/fs/remove" {
			f.mu.Lock()
			f.failList = "/dst"
			f.mu.Unlock()
		}
		f.handle(w, r)
	})
	if _, err := runFixture(t, cfg, s, false); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	delete(f.nodes, "/src/a.jpg")
	f.mu.Unlock()
	r, err := runFixture(t, cfg, s, false)
	if err == nil || r.Stats.Uncertain != 1 || f.removes != 1 {
		t.Fatalf("expected uncertain verification: %+v, %v", r, err)
	}

	f.mu.Lock()
	f.failList = ""
	delete(f.nodes, "/dst")
	f.mu.Unlock()
	r, err = runFixture(t, cfg, s, false)
	if err == nil || r.Stats.Uncertain != 1 || r.Stats.Deleted != 0 {
		t.Fatalf("unavailable target root was treated as verified absence: %+v, %v", r, err)
	}

	f.mu.Lock()
	f.add("/dst", true, 0)
	f.add("/src/a.jpg", false, 456)
	f.mu.Unlock()
	r, err = runFixture(t, cfg, s, false)
	if err != nil || r.Stats.Deleted != 1 || r.Stats.Copied != 1 || f.removes != 1 {
		t.Fatalf("verified absence did not release returned source: %+v, %v", r, err)
	}
}

func TestRetryWaitPreservesTerminalTaskAndRefreshesSource(t *testing.T) {
	f, cfg, s := setup(t)
	f.add("/src/a.jpg", false, 123)
	f.failCopy = true
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := Run(ctx, cfg, cfg.Jobs[0], alist.New(cfg.Alist), s)
		done <- err
	}()
	var waiting *model.Action
	for ctx.Err() == nil {
		a, err := s.Active("test", 1, "a.jpg")
		if err != nil {
			t.Fatal(err)
		}
		if a != nil && a.Phase == "retry_wait" {
			waiting = a
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	err := <-done
	if !errors.Is(err, context.Canceled) || waiting == nil || waiting.TaskID != "" || waiting.RetryAt == nil || !waiting.RetryAt.After(time.Now()) {
		t.Fatalf("invalid persisted retry: %+v, %v", waiting, err)
	}

	var previousTask string
	if err := s.DB.QueryRow("SELECT id FROM alist_tasks").Scan(&previousTask); err != nil {
		t.Fatal(err)
	}
	record, err := s.Task(cfg.Alist.URL, previousTask)
	if err != nil || record == nil || record.ActionID != waiting.ID || record.State != model.TaskFailed {
		t.Fatalf("failed attempt lost its task record: %+v, %v", record, err)
	}
	elapsed := time.Now().Add(-time.Second)
	waiting.RetryAt = &elapsed
	if err := s.SaveAction(waiting); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.add("/src/a.jpg", false, 456)
	f.failCopy = false
	f.mu.Unlock()
	if _, err := runFixture(t, cfg, s, false); err != nil {
		t.Fatal(err)
	}
	r, err := runFixture(t, cfg, s, false)
	if err != nil || r.Stats.Skipped != 1 || f.copies != 2 {
		t.Fatalf("source snapshot stayed stale: %+v, %v", r, err)
	}
}

func TestPreviewReportsAttentionAndReclaimsInventory(t *testing.T) {
	f, cfg, s := setup(t)
	f.add("/src/a.jpg", false, 123)
	f.add("/src/b", false, 123)
	f.add("/dst/b", true, 0)
	if err := s.SaveEntry(model.Entry{JobID: "test", Mapping: 1, Rel: "a.jpg", Source: f.nodes["/src/a.jpg"], TargetPending: true}); err != nil {
		t.Fatal(err)
	}
	a := model.Action{ID: model.ID(), JobID: "test", Mapping: 1, RunID: "old", Kind: "copy", Rel: "a.jpg", Phase: "uncertain", ResumePhase: "submitting", CreatedAt: time.Now().UTC()}
	if err := s.SaveAction(&a); err != nil {
		t.Fatal(err)
	}
	r, err := runFixture(t, cfg, s, true)
	var attention *model.AttentionError
	if !errors.As(err, &attention) || r.State != "preview" || r.Stats.Uncertain != 1 || r.Stats.Conflicts != 1 || r.Stats.CopyPlanned != 0 {
		t.Fatalf("preview did not surface attention: %+v, %v", r, err)
	}
	var inventories int
	if err := s.DB.QueryRow("SELECT count(*) FROM scan_entries").Scan(&inventories); err != nil || inventories != 0 {
		t.Fatalf("preview scan inventory remained: rows=%d, error=%v", inventories, err)
	}
}

func TestUnauthorizedCopyStopsQueuedOperations(t *testing.T) {
	f, cfg, s := setup(t)
	f.add("/src/a.jpg", false, 123)
	f.add("/src/b.jpg", false, 123)
	var submitted atomic.Int32
	useFixtureHandler(t, cfg, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/fs/copy" {
			submitted.Add(1)
			json.NewEncoder(w).Encode(map[string]any{"code": 401, "message": "token expired"})
			return
		}
		f.handle(w, r)
	})
	r, err := runFixture(t, cfg, s, false)
	if !alist.IsUnauthorized(err) || r.Stats.Failed != 0 || submitted.Load() != 1 {
		t.Fatalf("authentication failure drained the queue: %+v, %v, submissions=%d", r, err, submitted.Load())
	}
	a, err := s.Active("test", 1, "a.jpg")
	if err != nil || a == nil || a.Phase != "planned" || a.Attempts != 0 {
		t.Fatalf("rejected submission lost its retryable state: %+v, %v", a, err)
	}
}

func TestDisableOnlyWritesWhenStateChanges(t *testing.T) {
	_, cfg, s := setup(t)
	j := &cfg.Jobs[0]
	if _, err := s.ResolveJob(*j, cfg.Alist.URL, true); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	entry := model.Entry{JobID: j.ID, Mapping: 1, Rel: "a.jpg", MissingSince: &now, DeleteDueAt: &now}
	if err := s.SaveEntry(entry); err != nil {
		t.Fatal(err)
	}
	_, err := s.DB.Exec(`
CREATE TEMP TABLE writes(table_name TEXT);
CREATE TEMP TRIGGER count_entry_writes AFTER UPDATE ON entries BEGIN INSERT INTO writes VALUES('entries'); END;
CREATE TEMP TRIGGER count_job_writes AFTER UPDATE ON jobs BEGIN INSERT INTO writes VALUES('jobs'); END;
`)
	if err != nil {
		t.Fatal(err)
	}
	j.Enabled = false
	for range 2 {
		if err = Disable(s, cfg); err != nil {
			t.Fatal(err)
		}
	}
	for _, table := range []string{"jobs", "entries"} {
		var writes int
		if err = s.DB.QueryRow("SELECT count(*) FROM writes WHERE table_name=?", table).Scan(&writes); err != nil || writes != 1 {
			t.Fatalf("unexpected %s writes after disabling twice: %d, %v", table, writes, err)
		}
	}
}
