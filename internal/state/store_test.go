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
