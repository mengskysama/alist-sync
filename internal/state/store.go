package state

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"alist-sync/internal/config"
	"alist-sync/internal/model"
	_ "modernc.org/sqlite"
)

type querier interface {
	Exec(string, ...any) (sql.Result, error)
	Query(string, ...any) (*sql.Rows, error)
	QueryRow(string, ...any) *sql.Row
}

type Store struct {
	DB *sql.DB
	q  querier
}

func Open(filename string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(filename), 0700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filename, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	f.Close()
	db, err := sql.Open("sqlite", filename)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	s := &Store{DB: db, q: db}
	if _, err = db.Exec("PRAGMA busy_timeout=5000"); err != nil {
		db.Close()
		return nil, err
	}
	if err := s.ensureSchema(); err != nil {
		db.Close()
		return nil, err
	}
	if _, err = db.Exec("PRAGMA journal_mode=WAL"); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error { return s.DB.Close() }

func (s *Store) Transaction(fn func(*Store) error) error {
	if _, inTx := s.q.(*sql.Tx); inTx {
		return fmt.Errorf("nested transactions are not supported")
	}
	tx, err := s.DB.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = fn(&Store{DB: s.DB, q: tx}); err != nil {
		return err
	}
	return tx.Commit()
}

func encode(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return string(b)
}

func readOne[T any](row *sql.Row) (*T, error) {
	var raw string
	if err := row.Scan(&raw); err == sql.ErrNoRows {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	var value T
	if err := json.Unmarshal([]byte(raw), &value); err != nil {
		return nil, err
	}
	return &value, nil
}

func readAll[T any](q querier, query string, args ...any) ([]T, error) {
	rows, err := q.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []T{}
	for rows.Next() {
		var raw string
		if err = rows.Scan(&raw); err != nil {
			return nil, err
		}
		var item T
		if err = json.Unmarshal([]byte(raw), &item); err != nil {
			return nil, err
		}
		result = append(result, item)
	}
	return result, rows.Err()
}

func (s *Store) Job(id string) (*model.JobState, error) {
	return readOne[model.JobState](s.q.QueryRow("SELECT data FROM jobs WHERE id=?", id))
}

func (s *Store) ResolveJob(j config.Job, instance string, save bool) (*model.JobState, error) {
	old, err := s.Job(j.ID)
	if err != nil {
		return nil, err
	}
	instance = config.NormalizeURL(instance)
	policy := fmt.Sprintf("%s:%d:%t", j.DeletePolicy.Mode, j.DeletePolicy.DelayDays, j.Enabled)
	state := model.JobState{
		ID:            j.ID,
		Instance:      instance,
		Mapping:       1,
		PolicyVersion: 1,
		SourceRoot:    j.Source.Root(),
		TargetRoot:    j.Destination.Root(),
		Policy:        policy,
	}
	if old != nil {
		state.Mapping = old.Mapping
		state.PolicyVersion = old.PolicyVersion
		state.SourceIsFile = old.SourceIsFile
		if config.NormalizeURL(old.Instance) != instance || old.SourceRoot != state.SourceRoot || old.TargetRoot != state.TargetRoot {
			state.Mapping++
			state.SourceIsFile = false
		}
		if old.Policy != policy {
			state.PolicyVersion++
		}
	}
	if save && (old == nil || *old != state) {
		err = s.SaveJob(state)
	}
	return &state, err
}

func (s *Store) SaveJob(j model.JobState) error {
	_, err := s.q.Exec(
		"INSERT INTO jobs(id,data) VALUES(?,?) ON CONFLICT(id) DO UPDATE SET data=excluded.data WHERE jobs.data<>excluded.data",
		j.ID, encode(j),
	)
	return err
}

func (s *Store) SaveRun(r model.Run) error {
	_, err := s.q.Exec(
		"INSERT INTO runs(id,job_id,state,created,data) VALUES(?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET state=excluded.state,data=excluded.data",
		r.ID, r.JobID, string(r.State), r.StartedAt.Format(time.RFC3339Nano), encode(r),
	)
	return err
}

const MaxRunsPerJob = 200

func (s *Store) LatestRuns(job string) ([]model.Run, error) {
	query := "SELECT data FROM runs"
	var args []any
	if job != "" {
		query += " WHERE job_id=?"
		args = append(args, job)
	}
	query += " ORDER BY created DESC LIMIT 20"
	return readAll[model.Run](s.q, query, args...)
}

func (s *Store) FailInterruptedRuns() error {
	return s.Transaction(func(tx *Store) error {
		stale, err := readAll[model.Run](
			tx.q,
			"SELECT data FROM runs WHERE state IN (?,?,?)",
			string(model.RunScanning), string(model.RunPlanning), string(model.RunExecuting),
		)
		if err != nil {
			return err
		}
		if len(stale) == 0 {
			return nil
		}
		now := time.Now().UTC()
		for _, r := range stale {
			r.State = model.RunFailed
			r.EndedAt = &now
			r.Error = "interrupted before completion"
			if err := tx.SaveRun(r); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) PruneRuns(jobID string, keep int) error {
	if keep < 1 {
		return nil
	}
	_, err := s.q.Exec(
		"DELETE FROM runs WHERE job_id=? AND id NOT IN (SELECT id FROM runs WHERE job_id=? ORDER BY created DESC, id DESC LIMIT ?)",
		jobID, jobID, keep,
	)
	return err
}

func (s *Store) Entry(job string, mapping int, rel string) (*model.Entry, error) {
	return readOne[model.Entry](s.q.QueryRow("SELECT data FROM entries WHERE job_id=? AND mapping=? AND rel=?", job, mapping, rel))
}

func (s *Store) Entries(job string, mapping int) (map[string]model.Entry, error) {
	list, err := readAll[model.Entry](s.q, "SELECT data FROM entries WHERE job_id=? AND mapping=?", job, mapping)
	if err != nil {
		return nil, err
	}
	result := make(map[string]model.Entry, len(list))
	for _, e := range list {
		result[e.Rel] = e
	}
	return result, nil
}

func (s *Store) SaveEntry(e model.Entry) error {
	_, err := s.q.Exec(
		"INSERT INTO entries(job_id,mapping,rel,data) VALUES(?,?,?,?) ON CONFLICT(job_id,mapping,rel) DO UPDATE SET data=excluded.data",
		e.JobID, e.Mapping, e.Rel, encode(e),
	)
	return err
}

func (s *Store) SaveInflightCopy(c model.InflightCopy) error {
	_, err := s.q.Exec(
		"INSERT INTO inflight_copies(job_id,mapping,rel,created,data) VALUES(?,?,?,?,?) ON CONFLICT(job_id,mapping,rel) DO UPDATE SET created=excluded.created,data=excluded.data",
		c.JobID, c.Mapping, c.Rel, c.CreatedAt.Format(time.RFC3339Nano), encode(c),
	)
	return err
}

func (s *Store) DeleteInflightCopy(job string, mapping int, rel string) error {
	_, err := s.q.Exec("DELETE FROM inflight_copies WHERE job_id=? AND mapping=? AND rel=?", job, mapping, rel)
	return err
}

func (s *Store) InflightCopies(job string, mapping int) (map[string]model.InflightCopy, error) {
	list, err := readAll[model.InflightCopy](s.q, "SELECT data FROM inflight_copies WHERE job_id=? AND mapping=?", job, mapping)
	if err != nil {
		return nil, err
	}
	result := make(map[string]model.InflightCopy, len(list))
	for _, c := range list {
		result[c.Rel] = c
	}
	return result, nil
}

const MaxInflightList = 200

func (s *Store) ListInflightCopies(job string) ([]model.InflightCopy, error) {
	query := "SELECT data FROM inflight_copies"
	var args []any
	if job != "" {
		query += " WHERE job_id=?"
		args = append(args, job)
	}
	query += " ORDER BY created,rel LIMIT ?"
	args = append(args, MaxInflightList)
	return readAll[model.InflightCopy](s.q, query, args...)
}
