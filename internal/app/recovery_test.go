package app

import (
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
			j.DeletePolicy.Mode = config.DeleteImmediate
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

func TestEmptyDirectoriesAreCreatedBeforeCopyAndRecovered(t *testing.T) {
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
				_ = json.NewEncoder(w).Encode(map[string]any{"code": 500, "message": "mkdir outcome unavailable"})
				return
			}
		}
		f.handle(w, r)
	})

	r, err := runFixture(t, cfg, s, false)
	if err == nil || r.Stats.MkdirPlanned != 2 || r.Stats.MkdirSucceeded != 1 || r.Stats.CopyPlanned != 1 || r.Stats.Copied != 1 || r.Stats.Failed != 1 {
		t.Fatalf("unexpected first run: %+v, %v", r.Stats, err)
	}
	r, err = runFixture(t, cfg, s, false)
	if err != nil || r.Stats.MkdirPlanned != 0 || r.Stats.CopyPlanned != 0 || r.Stats.Failed != 0 {
		t.Fatalf("next run did not observe created directory: %+v, %v", r.Stats, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(writes, []string{"/api/fs/mkdir", "/api/fs/mkdir", "/api/fs/copy"}) {
		t.Fatalf("unexpected operation order: %v", writes)
	}
}

func TestDeleteReconcilesAfterFailedVerificationWhenTargetIsReachable(t *testing.T) {
	f, cfg, s := setup(t)
	cfg.Jobs[0].DeletePolicy.Mode = config.DeleteImmediate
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

	// Remove succeeds on remote, but post-delete verification fails.
	r, err := runFixture(t, cfg, s, false)
	if err == nil || r.Stats.Failed != 1 || r.Stats.Deleted != 0 || f.removes != 1 {
		t.Fatalf("expected failed verification: %+v, %v", r.Stats, err)
	}

	// Destination root outage prevents marking deletion complete.
	f.mu.Lock()
	f.failList = ""
	delete(f.nodes, "/dst")
	f.mu.Unlock()
	r, err = runFixture(t, cfg, s, false)
	if err == nil || r.Stats.Deleted != 0 {
		t.Fatalf("unavailable target root was treated as verified absence: %+v, %v", r.Stats, err)
	}

	// Once destination root is reachable (with a.jpg absent), deletion commits without extra remove.
	f.mu.Lock()
	f.add("/dst", true, 0)
	f.mu.Unlock()
	r, err = runFixture(t, cfg, s, false)
	if err != nil || r.Stats.Deleted != 1 || f.removes != 1 {
		t.Fatalf("reachable target did not reconcile absence: %+v, %v, removes=%d", r.Stats, err, f.removes)
	}
}

func TestFailedCopyRetriesWithFreshSourceNextRound(t *testing.T) {
	f, cfg, s := setup(t)
	f.add("/src/a.jpg", false, 123)
	f.failCopy = true
	if _, err := runFixture(t, cfg, s, false); err == nil {
		t.Fatal("expected copy failure")
	}
	if f.copies != 2 {
		t.Fatalf("expected %d in-round attempts, got %d", cfg.Jobs[0].MaxAttempts, f.copies)
	}

	// Source changes before next round; next round copies the updated source cleanly.
	f.mu.Lock()
	f.add("/src/a.jpg", false, 456)
	f.failCopy = false
	f.mu.Unlock()
	r, err := runFixture(t, cfg, s, false)
	if err != nil || r.Stats.Copied != 1 || f.nodes["/dst/a.jpg"].Size != 456 {
		t.Fatalf("next round did not copy updated source: %+v, %v", r.Stats, err)
	}
	r, err = runFixture(t, cfg, s, false)
	if err != nil || r.Stats.Skipped != 1 || f.copies != 3 {
		t.Fatalf("source snapshot stayed stale: %+v, %v", r.Stats, err)
	}
}

func TestPreviewReportsConflictsWithoutMutatingState(t *testing.T) {
	f, cfg, s := setup(t)
	f.add("/src/a.jpg", false, 123)
	f.add("/src/b", false, 123)
	f.add("/dst/b", true, 0)
	r, err := runFixture(t, cfg, s, true)
	var attention *model.AttentionError
	if !errors.As(err, &attention) || r.State != model.RunPreview || r.Stats.Conflicts != 1 || r.Stats.CopyPlanned != 1 || f.writes != 0 {
		t.Fatalf("preview did not surface conflict cleanly: %+v, %v, writes=%d", r, err, f.writes)
	}
	if entry, err := s.Entry("test", 1, "a.jpg"); err != nil || entry != nil {
		t.Fatalf("preview mutated entries: %+v, %v", entry, err)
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
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 401, "message": "token expired"})
			return
		}
		f.handle(w, r)
	})
	r, err := runFixture(t, cfg, s, false)
	if !alist.IsUnauthorized(err) || r.Stats.Failed != 0 || submitted.Load() != 1 {
		t.Fatalf("authentication failure drained the queue: %+v, %v, submissions=%d", r, err, submitted.Load())
	}
}

func TestUnauthorizedMkdirDoesNotIncrementFailed(t *testing.T) {
	f, cfg, s := setup(t)
	f.add("/src/empty1", true, 0)
	f.add("/src/empty2", true, 0)
	var calls atomic.Int32
	useFixtureHandler(t, cfg, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/fs/mkdir" {
			calls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 401, "message": "token expired"})
			return
		}
		f.handle(w, r)
	})
	r, err := runFixture(t, cfg, s, false)
	if !alist.IsUnauthorized(err) || r.Stats.Failed != 0 || calls.Load() != 1 {
		t.Fatalf("unauthorized mkdir counted as failure or continued: %+v, %v, calls=%d", r.Stats, err, calls.Load())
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

func TestFailedCopySubmissionRetriesNextRound(t *testing.T) {
	f, cfg, s := setup(t)
	f.add("/src/a.jpg", false, 123)
	var failFirstCopy atomic.Bool
	failFirstCopy.Store(true)
	useFixtureHandler(t, cfg, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/fs/copy" && failFirstCopy.CompareAndSwap(true, false) {
			f.mu.Lock()
			f.add("/dst/a.jpg", false, 123)
			f.mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 500, "message": "connection lost"})
			return
		}
		f.handle(w, r)
	})

	// Round 1: copy submission fails without task ID; stops this file for this round.
	r, err := runFixture(t, cfg, s, false)
	if err == nil || r.Stats.Failed != 1 || r.Stats.Copied != 0 {
		t.Fatalf("round 1 expected failed submission: %+v, %v", r.Stats, err)
	}

	// Round 2: retries cleanly and succeeds even though destination already has a file.
	r, err = runFixture(t, cfg, s, false)
	if err != nil || r.Stats.Copied != 1 || r.Stats.Conflicts != 0 {
		t.Fatalf("round 2 did not retry failed copy: %+v, %v", r.Stats, err)
	}

	// Round 3: skips cleanly.
	r, err = runFixture(t, cfg, s, false)
	if err != nil || r.Stats.Skipped != 1 || r.Stats.Copied != 0 {
		t.Fatalf("round 3 did not settle: %+v, %v", r.Stats, err)
	}
}

func TestLostTask404DropsInflightAndRetriesNextRound(t *testing.T) {
	f, cfg, s := setup(t)
	f.add("/src/a.jpg", false, 123)
	j := cfg.Jobs[0]
	js, err := s.ResolveJob(j, cfg.Alist.URL, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SaveInflightCopy(model.InflightCopy{
		JobID: j.ID, Mapping: js.Mapping, Rel: "a.jpg",
		TaskID: "lost-after-restart", Source: f.nodes["/src/a.jpg"], CreatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	// Round 1: polling returns 404 -> drops inflight record, fails this round without duplicate copy.
	r, err := runFixture(t, cfg, s, false)
	if err == nil || r.Stats.Failed != 1 || f.copies != 0 {
		t.Fatalf("round 1 expected 404 poll failure: %+v, %v, copies=%d", r.Stats, err, f.copies)
	}
	inflight, err := s.InflightCopies(j.ID, js.Mapping)
	if err != nil || len(inflight) != 0 {
		t.Fatalf("404 did not remove inflight copy: %+v, %v", inflight, err)
	}

	// Round 2: submits a fresh copy and succeeds.
	r, err = runFixture(t, cfg, s, false)
	if err != nil || r.Stats.Copied != 1 || f.copies != 1 {
		t.Fatalf("round 2 did not retry lost task: %+v, %v, copies=%d", r.Stats, err, f.copies)
	}
}

func TestTransientPollErrorKeepsInflightAndResumesNextRound(t *testing.T) {
	f, cfg, s := setup(t)
	f.add("/src/a.jpg", false, 123)
	var pollFail atomic.Bool
	pollFail.Store(true)
	useFixtureHandler(t, cfg, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/task/copy/info" && pollFail.Load() {
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 400, "message": "temporary query error"})
			return
		}
		f.handle(w, r)
	})

	j := cfg.Jobs[0]
	js, err := s.ResolveJob(j, cfg.Alist.URL, true)
	if err != nil {
		t.Fatal(err)
	}
	f.tasks["inflight-1"] = alist.Task{ID: "inflight-1", State: model.TaskRunning}
	if err := s.SaveInflightCopy(model.InflightCopy{
		JobID: j.ID, Mapping: js.Mapping, Rel: "a.jpg",
		TaskID: "inflight-1", Source: f.nodes["/src/a.jpg"], CreatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	// Round 1: non-404 poll error preserves inflight record so next round resumes polling.
	r, err := runFixture(t, cfg, s, false)
	if err == nil || r.Stats.Failed != 1 || f.copies != 0 {
		t.Fatalf("round 1 expected poll failure: %+v, %v", r.Stats, err)
	}
	inflight, err := s.InflightCopies(j.ID, js.Mapping)
	if err != nil || inflight["a.jpg"].TaskID != "inflight-1" {
		t.Fatalf("non-404 poll error dropped inflight copy: %+v, %v", inflight, err)
	}

	// Round 2: polling succeeds and commits without submitting a duplicate copy.
	pollFail.Store(false)
	f.mu.Lock()
	f.add("/dst/a.jpg", false, 123)
	f.mu.Unlock()
	r, err = runFixture(t, cfg, s, false)
	if err != nil || r.Stats.Copied != 1 || f.copies != 0 {
		t.Fatalf("round 2 did not resume existing TaskID: %+v, %v, copies=%d", r.Stats, err, f.copies)
	}
}

func TestFailedDeleteRetriesNextRoundWhenTargetRemains(t *testing.T) {
	f, cfg, s := setup(t)
	cfg.Jobs[0].DeletePolicy.Mode = config.DeleteImmediate
	f.add("/src/a.jpg", false, 123)
	var failFirstRemove atomic.Bool
	failFirstRemove.Store(true)
	useFixtureHandler(t, cfg, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/fs/remove" && failFirstRemove.CompareAndSwap(true, false) {
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 500, "message": "connection lost"})
			return
		}
		f.handle(w, r)
	})

	if _, err := runFixture(t, cfg, s, false); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	delete(f.nodes, "/src/a.jpg")
	f.mu.Unlock()

	// Round 2: remove fails, target file remains.
	r, err := runFixture(t, cfg, s, false)
	if err == nil || r.Stats.Failed != 1 || r.Stats.Deleted != 0 {
		t.Fatalf("round 2 expected failed delete: %+v, %v", r.Stats, err)
	}

	// Round 3: automatically retries delete and succeeds.
	r, err = runFixture(t, cfg, s, false)
	if err != nil || r.Stats.Deleted != 1 || f.removes != 1 {
		t.Fatalf("round 3 did not retry failed delete: %+v, %v, removes=%d", r.Stats, err, f.removes)
	}
	if _, exists := f.nodes["/dst/a.jpg"]; exists {
		t.Fatal("target file was not deleted on retry")
	}
}

func TestFailedDeleteClearsWhenSourceReturnsWithTargetPresent(t *testing.T) {
	f, cfg, s := setup(t)
	cfg.Jobs[0].DeletePolicy.Mode = config.DeleteImmediate
	f.add("/src/a.jpg", false, 123)
	original := f.nodes["/src/a.jpg"]
	var failFirstRemove atomic.Bool
	failFirstRemove.Store(true)
	useFixtureHandler(t, cfg, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/fs/remove" && failFirstRemove.CompareAndSwap(true, false) {
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 500, "message": "connection lost"})
			return
		}
		f.handle(w, r)
	})

	if _, err := runFixture(t, cfg, s, false); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	delete(f.nodes, "/src/a.jpg")
	f.mu.Unlock()
	if _, err := runFixture(t, cfg, s, false); err == nil {
		t.Fatal("expected delete failure")
	}

	// Source returns unchanged while destination file is still present.
	f.mu.Lock()
	f.nodes["/src/a.jpg"] = original
	f.mu.Unlock()
	r, err := runFixture(t, cfg, s, false)
	if err != nil || r.Stats.Skipped != 1 || r.Stats.Deleted != 0 || f.removes != 0 {
		t.Fatalf("source return did not cancel pending delete: %+v, %v, removes=%d", r.Stats, err, f.removes)
	}
}

func TestFailedResumedInflightRespectsMinAgeAndFreshSnapshot(t *testing.T) {
	f, cfg, s := setup(t)
	cfg.Jobs[0].MinAge = config.Duration(time.Hour)
	now := time.Now().UTC()

	// Original source snapshot from the earlier interrupted run.
	oldSrc := model.Object{ID: "old-id", Name: "a.jpg", Size: 100, Modified: now.Add(-2 * time.Hour)}
	// Current source file was modified 5 minutes ago (younger than min_age).
	f.add("/src/a.jpg", false, 250)
	curSrc := f.nodes["/src/a.jpg"]
	curSrc.Modified = now.Add(-5 * time.Minute)
	f.nodes["/src/a.jpg"] = curSrc

	j := cfg.Jobs[0]
	js, err := s.ResolveJob(j, cfg.Alist.URL, true)
	if err != nil {
		t.Fatal(err)
	}
	f.tasks["failed-resumed"] = alist.Task{ID: "failed-resumed", State: model.TaskFailed, Error: "remote error"}
	if err := s.SaveInflightCopy(model.InflightCopy{
		JobID: j.ID, Mapping: js.Mapping, Rel: "a.jpg",
		TaskID: "failed-resumed", Source: oldSrc, CreatedAt: now.Add(-time.Hour),
	}); err != nil {
		t.Fatal(err)
	}

	// Round 1: resumed task failed -> clears inflight and fails round without bypassing min_age.
	r, err := runFixture(t, cfg, s, false)
	if err == nil || r.Stats.Failed != 1 || r.Stats.Copied != 0 || f.copies != 0 {
		t.Fatalf("round 1 should not resubmit failed resumed task immediately: %+v, %v, copies=%d", r.Stats, err, f.copies)
	}
	if inflight, err := s.InflightCopies(j.ID, js.Mapping); err != nil || len(inflight) != 0 {
		t.Fatalf("failed resumed inflight copy was not cleared: %+v, %v", inflight, err)
	}
	if _, exists := f.tasks["failed-resumed"]; exists {
		t.Fatal("failed resumed remote task was not cleaned up")
	}

	// Round 2: source file is still younger than min_age -> skipped cleanly.
	r, err = runFixture(t, cfg, s, false)
	if err != nil || r.Stats.Skipped != 1 || r.Stats.Copied != 0 || f.copies != 0 {
		t.Fatalf("round 2 did not respect min_age: %+v, %v, copies=%d", r.Stats, err, f.copies)
	}

	// Round 3: once source file settles past min_age, copies with fresh snapshot.
	f.mu.Lock()
	curSrc.Modified = now.Add(-90 * time.Minute)
	f.nodes["/src/a.jpg"] = curSrc
	f.mu.Unlock()
	r, err = runFixture(t, cfg, s, false)
	if err != nil || r.Stats.Copied != 1 || f.copies != 1 {
		t.Fatalf("round 3 did not copy settled file: %+v, %v, copies=%d", r.Stats, err, f.copies)
	}
	entry, err := s.Entry(j.ID, js.Mapping, "a.jpg")
	if err != nil || entry == nil || entry.Source.Size != 250 {
		t.Fatalf("entry did not record fresh source snapshot: %+v, %v", entry, err)
	}

	// Round 4: unchanged fresh snapshot skips without recopying.
	r, err = runFixture(t, cfg, s, false)
	if err != nil || r.Stats.Skipped != 1 || r.Stats.Copied != 0 || f.copies != 1 {
		t.Fatalf("round 4 recopied settled file: %+v, %v, copies=%d", r.Stats, err, f.copies)
	}
}
