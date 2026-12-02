package app

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"alist-sync/internal/alist"
	"alist-sync/internal/config"
	"alist-sync/internal/model"
	"alist-sync/internal/state"
)

type fixture struct {
	mu                                         sync.Mutex
	nodes                                      map[string]model.Object
	tasks                                      map[string]alist.Task
	listed                                     map[string]bool
	failList                                   string
	copies, removes, writes, active, maxActive int
	copyBeforeScan                             bool
	taskDeletes                                int
	taskDeleteFailures                         int
	failCopy                                   bool
	listAfterCopy                              int
	badOverwrite                               int
	rejectListsAfterCopy                       bool
	executionStarted                           bool
	copyDestinations                           []string
	beforeList                                 func(path string)
	server                                     *httptest.Server
}

func newFixture(t *testing.T) *fixture {
	f := &fixture{nodes: map[string]model.Object{}, tasks: map[string]alist.Task{}, listed: map[string]bool{}}
	f.add("/", true, 0)
	f.add("/src", true, 0)
	f.add("/dst", true, 0)
	f.server = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.server.Close)
	return f
}
func (f *fixture) add(p string, dir bool, size int64) {
	f.nodes[p] = model.Object{ID: model.ID(), Name: path.Base(p), IsDir: dir, Size: size, Modified: time.Date(2024, 1, 2, 3, 4, 5, 123, time.UTC)}
}
func (f *fixture) handle(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	respond := func(code int, data any) {
		json.NewEncoder(w).Encode(map[string]any{"code": code, "data": data, "message": fmt.Sprintf("code %d", code)})
	}
	var req struct {
		Path      string   `json:"path"`
		Page      int      `json:"page"`
		Src       string   `json:"src_dir"`
		Dst       string   `json:"dst_dir"`
		Dir       string   `json:"dir"`
		Names     []string `json:"names"`
		Overwrite bool     `json:"overwrite"`
	}
	if r.Body != nil {
		json.NewDecoder(r.Body).Decode(&req)
	}
	switch r.URL.Path {
	case "/api/me":
		f.executionStarted = false
		respond(200, map[string]any{"username": "test"})
	case "/api/fs/list":
		if f.beforeList != nil {
			f.beforeList(req.Path)
		}
		if f.executionStarted {
			f.listAfterCopy++
			if f.rejectListsAfterCopy {
				respond(403, nil)
				return
			}
		}
		if req.Path == f.failList {
			respond(403, nil)
			return
		}
		node, ok := f.nodes[req.Path]
		if !ok || !node.IsDir {
			respond(404, nil)
			return
		}
		f.listed[req.Path] = true
		var objects []model.Object
		for p, o := range f.nodes {
			if p != req.Path && path.Dir(p) == req.Path {
				objects = append(objects, o)
			}
		}
		respond(200, map[string]any{"content": objects, "total": len(objects), "has_more": false})
	case "/api/fs/mkdir":
		f.writes++
		for p := req.Path; p != "/"; p = path.Dir(p) {
			if _, exists := f.nodes[p]; !exists {
				f.add(p, true, 0)
			}
		}
		respond(200, nil)
	case "/api/fs/copy":
		f.executionStarted = true
		f.copyDestinations = append(f.copyDestinations, req.Dst)
		if !req.Overwrite {
			f.badOverwrite++
			respond(403, nil)
			return
		}
		f.writes++
		f.copies++
		if !f.listed["/src"] || !f.listed["/dst"] {
			f.copyBeforeScan = true
		}
		if _, exists := f.nodes["/src/deep"]; exists && !f.listed["/src/deep"] {
			f.copyBeforeScan = true
		}
		o, exists := f.nodes[path.Join(req.Src, req.Names[0])]
		if !exists {
			respond(404, nil)
			return
		}
		o.ID = model.ID()
		o.Modified = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		for dir := req.Dst; dir != "/"; dir = path.Dir(dir) {
			if _, ok := f.nodes[dir]; !ok {
				f.add(dir, true, 0)
			}
		}
		if !f.failCopy {
			f.nodes[path.Join(req.Dst, o.Name)] = o
		}
		id := model.ID()
		task := alist.Task{ID: id, State: 1}
		if f.failCopy {
			task.State = 7
			task.Error = "simulated upload failure"
		}
		f.tasks[id] = task
		if task.State == 1 {
			f.active++
		}
		if f.active > f.maxActive {
			f.maxActive = f.active
		}
		respond(200, map[string]any{"tasks": []alist.Task{task}})
	case "/api/task/copy/info":
		task, exists := f.tasks[r.URL.Query().Get("tid")]
		if !exists {
			respond(404, nil)
			return
		}
		if task.State == 1 {
			task.State = 2
			f.tasks[task.ID] = task
			f.active--
		}
		respond(200, task)
	case "/api/task/copy/delete":
		if f.taskDeleteFailures > 0 {
			f.taskDeleteFailures--
			respond(503, nil)
			return
		}
		id := r.URL.Query().Get("tid")
		task, exists := f.tasks[id]
		if !exists {
			respond(404, nil)
			return
		}
		if task.State != 2 && task.State != 4 && task.State != 7 {
			respond(403, nil)
			return
		}
		delete(f.tasks, id)
		f.taskDeletes++
		respond(200, nil)
	case "/api/fs/remove":
		f.writes++
		f.removes++
		delete(f.nodes, path.Join(req.Dir, req.Names[0]))
		respond(200, nil)
	default:
		respond(404, nil)
	}
}
func setup(t *testing.T) (*fixture, *config.Config, *state.Store) {
	f := newFixture(t)
	t.Setenv("SYNC_TEST_TOKEN", "secret")
	cfg := &config.Config{
		Version: 1,
		Alist:   config.Alist{URL: f.server.URL, TokenEnv: "SYNC_TEST_TOKEN", RequestTimeout: config.Duration(time.Second), Concurrency: 1},
		Jobs: []config.Job{{
			ID:           "test",
			Enabled:      true,
			Source:       config.Endpoint{Mount: "/src"},
			Destination:  config.Endpoint{Mount: "/dst"},
			Compare:      config.CompareSizeMtime,
			DeletePolicy: config.DeletePolicy{Mode: config.DeleteKeep},
			Interval:     config.Duration(time.Hour),
			PollInterval: config.Duration(time.Millisecond),
			MaxAttempts:  2,
		}},
	}
	cfg.State.Database = filepath.Join(t.TempDir(), "state.db")
	s, err := state.Open(cfg.State.Database)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return f, cfg, s
}
func runFixture(t *testing.T, cfg *config.Config, s *state.Store, preview bool) (*model.Run, error) {
	t.Helper()
	if preview {
		return DryRun(context.Background(), cfg, cfg.Jobs[0], alist.New(cfg.Alist), s)
	}
	return Run(context.Background(), cfg, cfg.Jobs[0], alist.New(cfg.Alist), s)
}

func TestFullScanIncrementalAndCompareModeSwitch(t *testing.T) {
	f, cfg, s := setup(t)
	f.add("/src/a.jpg", false, 123)
	f.add("/src/deep", true, 0)
	f.add("/src/deep/b.jpg", false, 456)
	f.add("/dst/unmanaged.txt", false, 9)
	r, err := runFixture(t, cfg, s, false)
	if err != nil {
		t.Fatal(err)
	}
	if r.Stats.Copied != 2 || f.copyBeforeScan || f.maxActive > 1 {
		t.Fatalf("wrong initial run: %+v early=%t active=%d", r.Stats, f.copyBeforeScan, f.maxActive)
	}
	if _, exists := f.nodes["/dst/unmanaged.txt"]; !exists {
		t.Fatal("unmanaged target removed")
	}
	r, err = runFixture(t, cfg, s, false)
	if err != nil {
		t.Fatal(err)
	}
	if r.Stats.Skipped != 2 || r.Stats.Copied != 0 || f.copies != 2 {
		t.Fatalf("unchanged files copied: %+v", r.Stats)
	}
	obj := f.nodes["/src/a.jpg"]
	obj.Size = 321
	f.nodes["/src/a.jpg"] = obj
	cfg.Jobs[0].Compare = "mtime"
	r, err = runFixture(t, cfg, s, false)
	if err != nil || r.Stats.Skipped != 2 {
		t.Fatalf("mtime mode did not ignore size-only change: %+v %v", r, err)
	}
	base, err := s.Entry("test", 1, "a.jpg")
	if err != nil {
		t.Fatal(err)
	}
	if base.Source.Size != 123 {
		t.Fatal("skip polluted successful baseline")
	}
	cfg.Jobs[0].Compare = "size_mtime"
	r, err = runFixture(t, cfg, s, false)
	if err != nil {
		t.Fatal(err)
	}
	if r.Stats.Copied != 1 || r.Stats.Skipped != 1 {
		t.Fatalf("mode switch lost ignored size change: %+v", r.Stats)
	}
	if f.nodes["/dst/a.jpg"].Size != 321 || f.badOverwrite != 0 {
		t.Fatal("updated file was not directly overwritten")
	}
}

func TestFailedLastDirectoryNeverWrites(t *testing.T) {
	f, cfg, s := setup(t)
	f.add("/src/good.jpg", false, 123)
	f.add("/src/blocked", true, 0)
	f.failList = "/src/blocked"
	r, err := runFixture(t, cfg, s, false)
	if err == nil || r.State != "failed" {
		t.Fatal("expected scan failure")
	}
	if f.writes != 0 {
		t.Fatalf("wrote before whole scan completed: %d", f.writes)
	}
}

func TestDelayedDeletionRecoveryAndSourceReturn(t *testing.T) {
	f, cfg, s := setup(t)
	f.add("/src/a.jpg", false, 123)
	original := f.nodes["/src/a.jpg"]
	cfg.Jobs[0].DeletePolicy = config.DeletePolicy{Mode: "delayed", DelayDays: 7}
	if _, err := runFixture(t, cfg, s, false); err != nil {
		t.Fatal(err)
	}
	delete(f.nodes, "/src/a.jpg")
	r, err := runFixture(t, cfg, s, false)
	if err != nil || r.Stats.DeleteWaiting != 1 || f.removes != 0 {
		t.Fatalf("delay not respected: %+v %v", r, err)
	}
	base, _ := s.Entry("test", 1, "a.jpg")
	since := *base.MissingSince
	if _, err = runFixture(t, cfg, s, true); err != nil {
		t.Fatal(err)
	}
	base, _ = s.Entry("test", 1, "a.jpg")
	if !base.MissingSince.Equal(since) {
		t.Fatal("preview mutated timer")
	}
	f.nodes["/src/a.jpg"] = original
	if _, err = runFixture(t, cfg, s, false); err != nil {
		t.Fatal(err)
	}
	base, _ = s.Entry("test", 1, "a.jpg")
	if base.MissingSince != nil {
		t.Fatal("source return did not clear timer")
	}
	delete(f.nodes, "/src/a.jpg")
	if _, err = runFixture(t, cfg, s, false); err != nil {
		t.Fatal(err)
	}
	base, _ = s.Entry("test", 1, "a.jpg")
	past := time.Now().UTC().Add(-8 * 24 * time.Hour)
	base.MissingSince = &past
	if err = s.SaveEntry(*base); err != nil {
		t.Fatal(err)
	}
	r, err = runFixture(t, cfg, s, false)
	if err != nil || r.Stats.Deleted != 1 || f.removes != 1 {
		t.Fatalf("due file not deleted: %+v %v", r, err)
	}
	base, _ = s.Entry("test", 1, "a.jpg")
	if !base.TargetDeleted {
		t.Fatal("missing deletion tombstone")
	}
	f.nodes["/src/a.jpg"] = original
	r, err = runFixture(t, cfg, s, false)
	if err != nil || r.Stats.Copied != 1 {
		t.Fatalf("source return after deletion not recopied: %+v %v", r, err)
	}
}

func TestImmediateDeletionAndUnmanagedFiles(t *testing.T) {
	f, cfg, s := setup(t)
	f.add("/src/a.jpg", false, 123)
	f.add("/dst/other.jpg", false, 999)
	cfg.Jobs[0].DeletePolicy.Mode = "immediate"
	if _, err := runFixture(t, cfg, s, false); err != nil {
		t.Fatal(err)
	}
	delete(f.nodes, "/src/a.jpg")
	r, err := runFixture(t, cfg, s, false)
	if err != nil || r.Stats.Deleted != 1 {
		t.Fatalf("immediate deletion failed: %+v %v", r, err)
	}
	if _, exists := f.nodes["/dst/other.jpg"]; !exists {
		t.Fatal("unmanaged file deleted")
	}
}

func TestSourceRootFailurePreventsDueDeletion(t *testing.T) {
	f, cfg, s := setup(t)
	f.add("/src/a.jpg", false, 123)
	cfg.Jobs[0].DeletePolicy.Mode = "immediate"
	if _, err := runFixture(t, cfg, s, false); err != nil {
		t.Fatal(err)
	}
	delete(f.nodes, "/src")
	delete(f.nodes, "/src/a.jpg")
	if _, err := runFixture(t, cfg, s, false); err == nil {
		t.Fatal("missing directory root treated as empty")
	}
	if f.removes != 0 {
		t.Fatal("deleted backup during root outage")
	}
}

func TestPreviewDoesNotCreateBaselineOrCopy(t *testing.T) {
	f, cfg, s := setup(t)
	f.add("/src/a.jpg", false, 123)
	r, err := runFixture(t, cfg, s, true)
	if err != nil || r.Stats.CopyPlanned != 1 {
		t.Fatalf("preview failed: %+v %v", r, err)
	}
	base, _ := s.Entry("test", 1, "a.jpg")
	if base != nil || f.writes != 0 {
		t.Fatal("preview changed backup state or remote data")
	}
}

func TestSourceReturnsDuringDeletePreflightClearsTimer(t *testing.T) {
	f, cfg, s := setup(t)
	f.add("/src/a.jpg", false, 123)
	original := f.nodes["/src/a.jpg"]
	cfg.Jobs[0].DeletePolicy.Mode = "immediate"
	if _, err := runFixture(t, cfg, s, false); err != nil {
		t.Fatal(err)
	}
	delete(f.nodes, "/src/a.jpg")
	srcLists := 0
	f.beforeList = func(p string) {
		if p == "/src" {
			srcLists++
			if srcLists == 2 {
				f.nodes["/src/a.jpg"] = original
			}
		}
	}
	if _, err := runFixture(t, cfg, s, false); err != nil {
		t.Fatal(err)
	}
	entry, err := s.Entry("test", 1, "a.jpg")
	if err != nil {
		t.Fatal(err)
	}
	if f.removes != 0 || srcLists < 2 || entry.MissingSince != nil || entry.DeleteDueAt != nil {
		t.Fatal("returning source left deletion timer active")
	}
}

func TestOwnTerminalTaskRecordsAreRemoved(t *testing.T) {
	f, cfg, s := setup(t)
	f.add("/src/a.jpg", false, 123)
	f.tasks["unrelated"] = alist.Task{ID: "unrelated", State: 2}
	if _, err := runFixture(t, cfg, s, false); err != nil {
		t.Fatal(err)
	}
	if f.taskDeletes != 1 || len(f.tasks) != 1 || f.tasks["unrelated"].ID != "unrelated" {
		t.Fatal("cleanup touched unrelated tasks or left owned task")
	}
}

func TestFailedTaskRecordsCleanedForEveryAttempt(t *testing.T) {
	f, cfg, s := setup(t)
	f.add("/src/a.jpg", false, 123)
	f.add("/dst/a.jpg", false, 9)
	old := f.nodes["/dst/a.jpg"]
	f.failCopy = true
	if _, err := runFixture(t, cfg, s, false); err == nil {
		t.Fatal("expected upload failure")
	}
	if f.taskDeletes != 2 || len(f.tasks) != 0 {
		t.Fatalf("failed attempt tasks leaked: deletes=%d tasks=%d", f.taskDeletes, len(f.tasks))
	}
	if f.nodes["/dst/a.jpg"].ID != old.ID {
		t.Fatal("failed copy replaced old backup")
	}
}

func TestCleanupFailureRetriesWithoutRecopying(t *testing.T) {
	f, cfg, s := setup(t)
	f.add("/src/a.jpg", false, 123)
	f.taskDeleteFailures = 3
	r, err := runFixture(t, cfg, s, false)
	if err == nil || r.Stats.Copied != 1 || r.Stats.TaskCleanupPending != 1 {
		t.Fatalf("cleanup failure not persisted: %+v %v", r, err)
	}
	r, err = runFixture(t, cfg, s, false)
	if err != nil || r.Stats.Skipped != 1 || r.Stats.Copied != 0 || r.Stats.TaskCleanupPending != 0 || len(f.tasks) != 0 {
		t.Fatalf("cleanup retry recopied or leaked task: %+v %v", r, err)
	}
}

func TestDirectCopyDefersTargetBindingWithoutPostLists(t *testing.T) {
	f, cfg, s := setup(t)
	f.add("/src/a.jpg", false, 123)
	f.add("/src/deep", true, 0)
	f.add("/src/deep/b.jpg", false, 456)
	f.add("/dst/a.jpg", false, 9)
	f.rejectListsAfterCopy = true
	r, err := runFixture(t, cfg, s, false)
	if err != nil || r.Stats.Copied != 2 {
		t.Fatalf("direct copy failed: %+v %v", r, err)
	}
	if f.listAfterCopy != 0 || f.badOverwrite != 0 {
		t.Fatalf("execution queried files or skipped overwrite: lists=%d bad_overwrite=%d", f.listAfterCopy, f.badOverwrite)
	}
	for _, dir := range f.copyDestinations {
		if !strings.HasPrefix(dir, "/dst") {
			t.Fatalf("copy destination is not under destination root: %s", dir)
		}
	}
	entry, err := s.Entry("test", 1, "a.jpg")
	if err != nil {
		t.Fatal(err)
	}
	if entry == nil || !entry.TargetPending || entry.Target.ID != "" {
		t.Fatal("copy did not defer target identity observation")
	}
	r, err = runFixture(t, cfg, s, false)
	if err != nil || r.Stats.Skipped != 2 || r.Stats.Copied != 0 {
		t.Fatalf("next scan misidentified own overwrite: %+v %v", r, err)
	}
	entry, err = s.Entry("test", 1, "a.jpg")
	if err != nil {
		t.Fatal(err)
	}
	if entry.TargetPending || entry.Target.ID != f.nodes["/dst/a.jpg"].ID {
		t.Fatal("next complete scan did not bind target identity")
	}
}

func TestRecoverCleanedTaskWithoutRecopy(t *testing.T) {
	f, cfg, s := setup(t)
	f.add("/src/a.jpg", false, 123)
	f.add("/dst/a.jpg", false, 123)
	j := cfg.Jobs[0]
	js, err := s.ResolveJob(j, cfg.Alist.URL, true)
	if err != nil {
		t.Fatal(err)
	}
	a := model.Action{ID: model.ID(), JobID: j.ID, Mapping: js.Mapping, RunID: "interrupted", Kind: model.ActionCopy, Rel: "a.jpg", Source: f.nodes["/src/a.jpg"], TaskID: "already-cleaned", Phase: model.PhaseCopying, CreatedAt: time.Now().UTC()}
	if err = s.SaveAction(&a); err != nil {
		t.Fatal(err)
	}
	if err = s.SaveTask(model.TaskRecord{Instance: cfg.Alist.URL, ID: a.TaskID, ActionID: a.ID, JobID: j.ID, State: model.TaskSucceeded}); err != nil {
		t.Fatal(err)
	}
	r, err := runFixture(t, cfg, s, false)
	if err != nil || r.Stats.Copied != 1 || f.copies != 0 {
		t.Fatalf("cleaned task did not recover: %+v %v", r, err)
	}
}

func TestUnknownDirectSubmissionDoesNotAdoptForeignTask(t *testing.T) {
	f, cfg, s := setup(t)
	f.add("/src/a.jpg", false, 123)
	j := cfg.Jobs[0]
	js, err := s.ResolveJob(j, cfg.Alist.URL, true)
	if err != nil {
		t.Fatal(err)
	}
	a := model.Action{ID: model.ID(), JobID: j.ID, Mapping: js.Mapping, RunID: "old", Kind: "copy", Rel: "a.jpg", Source: f.nodes["/src/a.jpg"], Phase: "submitting", CreatedAt: time.Now().UTC()}
	if err = s.SaveAction(&a); err != nil {
		t.Fatal(err)
	}
	f.tasks["foreign"] = alist.Task{ID: "foreign", State: 2}
	r, err := runFixture(t, cfg, s, false)
	if err == nil || r.Stats.Uncertain == 0 || f.copies != 0 || f.taskDeletes != 0 {
		t.Fatalf("unsafe submission recovery: %+v %v", r, err)
	}
	persisted, err := s.Active(j.ID, js.Mapping, a.Rel)
	if err != nil || persisted == nil || persisted.Phase != "uncertain" || persisted.TaskID != "" {
		t.Fatalf("interrupted submission was not preserved as uncertain: %+v, %v", persisted, err)
	}
}

func TestExcludeHiddenFilesPrunesDirectoriesAndCancelsOldQueue(t *testing.T) {
	f, cfg, s := setup(t)
	f.add("/src/visible.txt", false, 1)
	f.add("/src/.DS_Store", false, 2)
	f.add("/src/.cache", true, 0)
	f.add("/src/.cache/secret.txt", false, 3)
	f.failList = "/src/.cache" // Hidden directories must be pruned before a list request is made.
	cfg.Jobs[0].Exclude = []string{"**/.*"}
	j := cfg.Jobs[0]
	js, err := s.ResolveJob(j, cfg.Alist.URL, true)
	if err != nil {
		t.Fatal(err)
	}
	old := model.Action{ID: model.ID(), JobID: j.ID, Mapping: js.Mapping, RunID: "previous", Kind: "copy", Rel: ".cache/secret.txt", Phase: "planned", CreatedAt: time.Now().UTC()}
	if err = s.SaveAction(&old); err != nil {
		t.Fatal(err)
	}
	r, err := runFixture(t, cfg, s, false)
	if err != nil || r.Stats.Files != 1 || r.Stats.Copied != 1 || r.Stats.Uncertain != 0 {
		t.Fatalf("hidden exclusion failed: %+v %v", r, err)
	}
	if f.copies != 1 {
		t.Fatal("hidden file was submitted")
	}
	if _, ok := f.nodes["/dst/.DS_Store"]; ok {
		t.Fatal("hidden root file copied")
	}
	a, err := s.Active(j.ID, js.Mapping, old.Rel)
	if err != nil || a != nil {
		t.Fatal("old excluded queue entry remained active")
	}
}

func TestCopyProgressLogsCountOnlyPendingFiles(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("failure=%t", fail), func(t *testing.T) {
			f, cfg, s := setup(t)
			f.add("/src/already.txt", false, 1)
			if _, err := runFixture(t, cfg, s, false); err != nil {
				t.Fatal(err)
			}
			f.add("/src/deep", true, 0)
			f.add("/src/deep/a.txt", false, 2)
			f.add("/src/b.txt", false, 3)
			f.failCopy = fail
			cfg.Alist.Concurrency = 2
			var logs bytes.Buffer
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
			defer slog.SetDefault(previous)
			r, err := runFixture(t, cfg, s, false)
			if fail != (err != nil) {
				t.Fatalf("unexpected run outcome: %v", err)
			}
			if r.Stats.Skipped != 1 {
				t.Fatal("setup file was not skipped")
			}
			var last map[string]any
			events := 0
			for line := range bytes.SplitSeq(logs.Bytes(), []byte("\n")) {
				if len(line) == 0 {
					continue
				}
				var record map[string]any
				if err := json.Unmarshal(line, &record); err != nil {
					t.Fatal(err)
				}
				if record["msg"] != "copy progress" {
					continue
				}
				events++
				last = record
				if record["total_files"] != float64(2) || record["source_files"] != float64(3) || record["skipped_files"] != float64(1) {
					t.Fatalf("progress includes directories/skips as copies: %v", record)
				}
				if record["completed_files"].(float64)+record["failed_files"].(float64)+record["remaining_files"].(float64) != 2 {
					t.Fatalf("inconsistent progress: %v", record)
				}
			}
			if events < 6 || last["event"] != "finished" || last["remaining_files"] != float64(0) || last["running_files"] != float64(0) {
				t.Fatalf("missing final progress: %v", last)
			}
			if fail {
				if last["failed_files"] != float64(2) {
					t.Fatal(last)
				}
			} else if last["completed_files"] != float64(2) {
				t.Fatal(last)
			}
		})
	}
}

func TestConflictsAndTargetPendingMismatch(t *testing.T) {
	t.Run("externally modified destination reports conflict without overwrite", func(t *testing.T) {
		f, cfg, s := setup(t)
		f.add("/src/a.jpg", false, 123)
		// First run copies a.jpg; second run binds target identity.
		if _, err := runFixture(t, cfg, s, false); err != nil {
			t.Fatal(err)
		}
		if _, err := runFixture(t, cfg, s, false); err != nil {
			t.Fatal(err)
		}
		// Externally replace destination file with different content/ID.
		f.add("/dst/a.jpg", false, 999)
		r, err := runFixture(t, cfg, s, false)
		if err == nil || r.Stats.Conflicts != 1 || f.copies != 1 {
			t.Fatalf("external destination modification was not flagged as conflict: %+v, %v, copies=%d", r.Stats, err, f.copies)
		}
	})

	t.Run("previously deleted destination reappearing reports conflict", func(t *testing.T) {
		f, cfg, s := setup(t)
		f.add("/src/a.jpg", false, 123)
		original := f.nodes["/src/a.jpg"]
		cfg.Jobs[0].DeletePolicy.Mode = config.DeleteImmediate
		if _, err := runFixture(t, cfg, s, false); err != nil {
			t.Fatal(err)
		}
		delete(f.nodes, "/src/a.jpg")
		if _, err := runFixture(t, cfg, s, false); err != nil {
			t.Fatal(err)
		}
		// Both source and an external destination file reappear.
		f.nodes["/src/a.jpg"] = original
		f.add("/dst/a.jpg", false, 999)
		r, err := runFixture(t, cfg, s, false)
		if err == nil || r.Stats.Conflicts != 1 || f.copies != 1 {
			t.Fatalf("unexpected file at deleted destination was not flagged as conflict: %+v, %v", r.Stats, err)
		}
	})

	t.Run("target pending with mismatched size triggers recopy", func(t *testing.T) {
		f, cfg, s := setup(t)
		f.add("/src/a.jpg", false, 123)
		if _, err := runFixture(t, cfg, s, false); err != nil {
			t.Fatal(err)
		}
		// Before target identity is bound, destination has wrong size.
		f.add("/dst/a.jpg", false, 50)
		r, err := runFixture(t, cfg, s, false)
		if err != nil || r.Stats.Copied != 1 || f.nodes["/dst/a.jpg"].Size != 123 {
			t.Fatalf("target pending size mismatch did not trigger recopy: %+v, %v", r.Stats, err)
		}
	})
}

func TestCheckVerifiesSourceAndDestination(t *testing.T) {
	f, cfg, _ := setup(t)
	client := alist.New(cfg.Alist)
	if err := Check(context.Background(), cfg, cfg.Jobs[0], client); err != nil {
		t.Fatalf("valid check failed: %v", err)
	}

	// Destination is a file instead of a directory.
	f.add("/dst", false, 10)
	if err := Check(context.Background(), cfg, cfg.Jobs[0], client); err == nil {
		t.Fatal("expected error when destination is a file")
	}

	// Missing source root.
	f.add("/dst", true, 0)
	delete(f.nodes, "/src")
	if err := Check(context.Background(), cfg, cfg.Jobs[0], client); err == nil {
		t.Fatal("expected error when source root is missing")
	}
}
