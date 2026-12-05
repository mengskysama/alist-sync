package state

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"alist-sync/internal/config"
	"alist-sync/internal/model"
)

func TestOpenInitializesSchemaAndPreservesMappingAcrossURLNormalization(t *testing.T) {
	filename := filepath.Join(t.TempDir(), "state.db")
	s, err := Open(filename)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	withSlash := "http://localhost:5244/alist/"
	j := config.Job{ID: "photos", Source: config.Endpoint{Mount: "/nas"}, Destination: config.Endpoint{Mount: "/115"}, Enabled: true}
	job, err := s.ResolveJob(j, withSlash, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SaveEntry(model.Entry{JobID: j.ID, Mapping: job.Mapping, Rel: "a.jpg"}); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveInflightCopy(model.InflightCopy{JobID: j.ID, Mapping: job.Mapping, Rel: "b.jpg", TaskID: "tid-1", CreatedAt: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}

	var version int
	if err := s.DB.QueryRow("PRAGMA user_version").Scan(&version); err != nil || version != schemaVersion {
		t.Fatalf("unexpected initialized schema version %d: %v", version, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(filename)
	if err != nil {
		t.Fatal(err)
	}
	s = reopened
	canonical := config.NormalizeURL(withSlash)
	js, err := s.ResolveJob(j, canonical, true)
	if err != nil || js.Mapping != job.Mapping || js.Instance != canonical {
		t.Fatalf("mapping changed after URL normalization: %+v, %v", js, err)
	}
	reused, err := s.ResolveJob(j, withSlash, true)
	if err != nil || reused.Mapping != job.Mapping {
		t.Fatalf("adding slash changed mapping: %+v, %v", reused, err)
	}
	if entry, err := s.Entry(j.ID, js.Mapping, "a.jpg"); err != nil || entry == nil {
		t.Fatalf("entry not retained: %+v, %v", entry, err)
	}
	inflight, err := s.InflightCopies(j.ID, js.Mapping)
	if err != nil || inflight["b.jpg"].TaskID != "tid-1" {
		t.Fatalf("inflight copy not retained: %+v, %v", inflight, err)
	}
}

func TestOpenRejectsDatabasesWithUnsupportedSchema(t *testing.T) {
	for _, version := range []int{0, schemaVersion - 1, schemaVersion + 1} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			filename := filepath.Join(t.TempDir(), "state.db")
			db, err := sql.Open("sqlite", filename)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if _, err := db.Exec(fmt.Sprintf("CREATE TABLE original (value TEXT); INSERT INTO original VALUES ('source data'); PRAGMA user_version=%d;", version)); err != nil {
				t.Fatal(err)
			}
			if s, err := Open(filename); err == nil {
				s.Close()
				t.Fatalf("accepted existing database with schema version %d", version)
			}
			var persisted, tables int
			if err := db.QueryRow("SELECT user_version, (SELECT count(*) FROM sqlite_schema WHERE type='table') FROM pragma_user_version").Scan(&persisted, &tables); err != nil {
				t.Fatal(err)
			}
			if persisted != version || tables != 1 {
				t.Fatalf("unsupported database was changed: version=%d, tables=%d", persisted, tables)
			}
		})
	}
}

func TestNestedTransactionRejected(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	err = s.Transaction(func(tx *Store) error {
		return tx.Transaction(func(*Store) error { return nil })
	})
	if err == nil {
		t.Fatal("expected error for nested transaction")
	}
}

func TestEmptyStatusQueriesReturnNonNilSlices(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	runs, err := s.LatestRuns("")
	if err != nil || runs == nil || len(runs) != 0 {
		t.Fatalf("expected non-nil empty runs slice, got %#v, %v", runs, err)
	}
	inflight, err := s.ListInflightCopies("")
	if err != nil || inflight == nil || len(inflight) != 0 {
		t.Fatalf("expected non-nil empty inflight slice, got %#v, %v", inflight, err)
	}
}

func TestFailInterruptedRunsMarksOnlyInProgressRunsFailed(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	doneAt := base.Add(time.Minute)
	seed := []model.Run{
		{ID: "r-scan", JobID: "j1", State: model.RunScanning, StartedAt: base},
		{ID: "r-plan", JobID: "j1", State: model.RunPlanning, StartedAt: base.Add(time.Second)},
		{ID: "r-exec", JobID: "j1", State: model.RunExecuting, StartedAt: base.Add(2 * time.Second)},
		{ID: "r-done", JobID: "j1", State: model.RunFinished, StartedAt: base.Add(3 * time.Second), EndedAt: &doneAt},
		{ID: "r-prev", JobID: "j1", State: model.RunPreview, Preview: true, StartedAt: base.Add(4 * time.Second), EndedAt: &doneAt},
		{ID: "r-fail", JobID: "j1", State: model.RunFailed, StartedAt: base.Add(5 * time.Second), EndedAt: &doneAt, Error: "original error"},
	}
	for _, r := range seed {
		if err := s.SaveRun(r); err != nil {
			t.Fatal(err)
		}
	}

	if err := s.FailInterruptedRuns(); err != nil {
		t.Fatal(err)
	}

	runs, err := s.LatestRuns("j1")
	if err != nil {
		t.Fatal(err)
	}
	byID := map[string]model.Run{}
	for _, r := range runs {
		byID[r.ID] = r
	}
	for _, id := range []string{"r-scan", "r-plan", "r-exec"} {
		r := byID[id]
		if r.State != model.RunFailed || r.EndedAt == nil || r.Error == "" {
			t.Fatalf("interrupted run %s was not failed cleanly: %+v", id, r)
		}
		var colState string
		if err := s.DB.QueryRow("SELECT state FROM runs WHERE id=?", id).Scan(&colState); err != nil || colState != string(model.RunFailed) {
			t.Fatalf("runs.state column for %s = %q, %v", id, colState, err)
		}
	}
	if byID["r-done"].State != model.RunFinished || !byID["r-done"].EndedAt.Equal(doneAt) {
		t.Fatalf("finished run modified: %+v", byID["r-done"])
	}
	if byID["r-prev"].State != model.RunPreview || !byID["r-prev"].EndedAt.Equal(doneAt) {
		t.Fatalf("preview run modified: %+v", byID["r-prev"])
	}
	if byID["r-fail"].Error != "original error" || !byID["r-fail"].EndedAt.Equal(doneAt) {
		t.Fatalf("failed run modified: %+v", byID["r-fail"])
	}
}

func TestPruneRunsKeepsLatestPerJob(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	for i := range 5 {
		if err := s.SaveRun(model.Run{
			ID:        fmt.Sprintf("a-%d", i),
			JobID:     "job-a",
			State:     model.RunFinished,
			StartedAt: base.Add(time.Duration(i) * time.Minute),
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.SaveRun(model.Run{ID: "b-0", JobID: "job-b", State: model.RunFinished, StartedAt: base}); err != nil {
		t.Fatal(err)
	}

	if err := s.PruneRuns("job-a", 2); err != nil {
		t.Fatal(err)
	}

	runsA, err := s.LatestRuns("job-a")
	if err != nil {
		t.Fatal(err)
	}
	if len(runsA) != 2 || runsA[0].ID != "a-4" || runsA[1].ID != "a-3" {
		t.Fatalf("unexpected remaining runs for job-a: %+v", runsA)
	}
	runsB, err := s.LatestRuns("job-b")
	if err != nil || len(runsB) != 1 || runsB[0].ID != "b-0" {
		t.Fatalf("job-b runs were affected: %+v, %v", runsB, err)
	}
}

func TestListInflightCopiesRespectsMaxInflightList(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	if err := s.Transaction(func(tx *Store) error {
		for i := range MaxInflightList + 5 {
			if err := tx.SaveInflightCopy(model.InflightCopy{
				JobID:     "job-a",
				Mapping:   1,
				Rel:       fmt.Sprintf("file-%03d.jpg", i),
				TaskID:    fmt.Sprintf("tid-%03d", i),
				CreatedAt: base.Add(time.Duration(i) * time.Second),
			}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	got, err := s.ListInflightCopies("job-a")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != MaxInflightList {
		t.Fatalf("len(ListInflightCopies)=%d, want %d", len(got), MaxInflightList)
	}
}
