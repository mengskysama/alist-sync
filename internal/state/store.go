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

// activeAction matches the partial index predicate in v3 databases (including legacy 'source_changed').
// Keep this string identical to the index definition so SQLite continues using actions_active.
const activeAction = "phase NOT IN ('succeeded','deleted','canceled','failed','conflict','source_changed')"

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

func (s *Store) Task(instance, id string) (*model.TaskRecord, error) {
	return readOne[model.TaskRecord](s.q.QueryRow(
		"SELECT data FROM alist_tasks WHERE instance=? AND id=?",
		config.NormalizeURL(instance), id,
	))
}

func (s *Store) SaveTask(task model.TaskRecord) error {
	task.Instance = config.NormalizeURL(task.Instance)
	_, err := s.q.Exec(
		"INSERT INTO alist_tasks(instance,id,job_id,cleanup_pending,data) VALUES(?,?,?,?,?) ON CONFLICT(instance,id) DO UPDATE SET cleanup_pending=excluded.cleanup_pending,data=excluded.data",
		task.Instance, task.ID, task.JobID, task.CleanupPending, encode(task),
	)
	return err
}

func (s *Store) ForEachPendingTask(job, instance string, fn func(model.TaskRecord) error) error {
	return forEach(s.q, "FROM alist_tasks WHERE job_id=? AND instance=? AND cleanup_pending=1", "id", []any{job, config.NormalizeURL(instance)}, fn)
}

func (s *Store) PendingTaskCount(job, instance string) (int, error) {
	var n int
	err := s.q.QueryRow(
		"SELECT count(*) FROM alist_tasks WHERE job_id=? AND instance=? AND cleanup_pending=1",
		job, config.NormalizeURL(instance),
	).Scan(&n)
	return n, err
}

func (s *Store) SaveRun(r model.Run) error {
	_, err := s.q.Exec(
		"INSERT INTO runs(id,job_id,state,created,data) VALUES(?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET state=excluded.state,data=excluded.data",
		r.ID, r.JobID, string(r.State), r.StartedAt.Format(time.RFC3339Nano), encode(r),
	)
	return err
}

func (s *Store) CopyActionCount(job string, mapping int, run string) (int, error) {
	var count int
	err := s.q.QueryRow(
		"SELECT count(*) FROM actions WHERE job_id=? AND mapping=? AND run_id=? AND kind=? AND "+activeAction,
		job, mapping, run, string(model.ActionCopy),
	).Scan(&count)
	return count, err
}

func (s *Store) LatestRuns(job string) ([]model.Run, error) {
	query := "SELECT data FROM runs"
	var args []any
	if job != "" {
		query += " WHERE job_id=?"
		args = append(args, job)
	}
	query += " ORDER BY created DESC LIMIT 20"
	rows, err := s.q.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []model.Run{}
	for rows.Next() {
		var raw string
		if err = rows.Scan(&raw); err != nil {
			return nil, err
		}
		var r model.Run
		if err = json.Unmarshal([]byte(raw), &r); err != nil {
			return nil, err
		}
		result = append(result, r)
	}
	return result, rows.Err()
}

func (s *Store) AddScan(run string, side model.ScanSide, item model.ScanEntry) error {
	_, err := s.q.Exec("INSERT INTO scan_entries(run_id,endpoint,rel,data) VALUES(?,?,?,?)", run, string(side), item.Rel, encode(item))
	return err
}

func (s *Store) AddScans(run string, side model.ScanSide, items []model.ScanEntry) error {
	if len(items) == 0 {
		return nil
	}
	return s.Transaction(func(tx *Store) error {
		for _, item := range items {
			if err := tx.AddScan(run, side, item); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) ClearRunScans(run string) error {
	_, err := s.q.Exec("DELETE FROM scan_entries WHERE run_id=?", run)
	return err
}

func (s *Store) ClearScans() error {
	_, err := s.q.Exec("DELETE FROM scan_entries")
	return err
}

func (s *Store) Scan(run string, side model.ScanSide, rel string) (*model.ScanEntry, error) {
	return readOne[model.ScanEntry](s.q.QueryRow("SELECT data FROM scan_entries WHERE run_id=? AND endpoint=? AND rel=?", run, string(side), rel))
}

func (s *Store) ForEachScan(run string, side model.ScanSide, fn func(model.ScanEntry) error) error {
	return forEach(s.q, "FROM scan_entries WHERE run_id=? AND endpoint=?", "rel", []any{run, string(side)}, fn)
}

func (s *Store) Entry(job string, mapping int, rel string) (*model.Entry, error) {
	return readOne[model.Entry](s.q.QueryRow("SELECT data FROM entries WHERE job_id=? AND mapping=? AND rel=?", job, mapping, rel))
}

func (s *Store) SaveEntry(e model.Entry) error {
	_, err := s.q.Exec(
		"INSERT INTO entries(job_id,mapping,rel,data) VALUES(?,?,?,?) ON CONFLICT(job_id,mapping,rel) DO UPDATE SET data=excluded.data",
		e.JobID, e.Mapping, e.Rel, encode(e),
	)
	return err
}

func (s *Store) ForEachEntry(job string, mapping int, fn func(model.Entry) error) error {
	return forEach(s.q, "FROM entries WHERE job_id=? AND mapping=?", "rel", []any{job, mapping}, fn)
}

func (s *Store) SaveAction(a *model.Action) error {
	a.UpdatedAt = time.Now().UTC()
	_, err := s.q.Exec(
		"INSERT INTO actions(id,job_id,mapping,run_id,rel,kind,phase,created,data) VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET run_id=excluded.run_id,phase=excluded.phase,data=excluded.data",
		a.ID, a.JobID, a.Mapping, a.RunID, a.Rel, string(a.Kind), string(a.Phase), a.CreatedAt.Format(time.RFC3339Nano), encode(a),
	)
	return err
}

func (s *Store) Active(job string, mapping int, rel string) (*model.Action, error) {
	return readOne[model.Action](s.q.QueryRow(
		"SELECT data FROM actions WHERE job_id=? AND mapping=? AND rel=? AND "+activeAction,
		job, mapping, rel,
	))
}

func (s *Store) Pending(job string) ([]model.Action, error) {
	query := "SELECT data FROM actions WHERE " + activeAction
	var args []any
	if job != "" {
		query += " AND job_id=?"
		args = append(args, job)
	}
	query += " ORDER BY created,id LIMIT 200"
	rows, err := s.q.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []model.Action{}
	for rows.Next() {
		var raw string
		if err = rows.Scan(&raw); err != nil {
			return nil, err
		}
		var a model.Action
		if err = json.Unmarshal([]byte(raw), &a); err != nil {
			return nil, err
		}
		result = append(result, a)
	}
	return result, rows.Err()
}

func (s *Store) ForEachActiveAction(job string, mapping int, fn func(model.Action) error) error {
	return forEach(s.q, "FROM actions WHERE job_id=? AND mapping=? AND "+activeAction, "rel", []any{job, mapping}, fn)
}

func (s *Store) ForEachRunAction(job string, mapping int, run string, fn func(model.Action) error) error {
	return forEach(s.q, "FROM actions WHERE job_id=? AND mapping=? AND run_id=? AND "+activeAction, "rel", []any{job, mapping, run}, fn)
}

// Close every result batch before invoking callbacks, so reads and writes also work on one transaction/connection.
func forEach[T any](q querier, from, key string, args []any, fn func(T) error) error {
	const batch = 256
	selectRows := "SELECT " + key + ",data " + from
	order := " ORDER BY " + key + " LIMIT ?"
	query := selectRows + order
	params := append(append([]any{}, args...), batch)
	for {
		rows, err := q.Query(query, params...)
		if err != nil {
			return err
		}
		var last string
		var values []string
		for rows.Next() {
			var raw string
			if err = rows.Scan(&last, &raw); err != nil {
				rows.Close()
				return err
			}
			values = append(values, raw)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		for _, raw := range values {
			var value T
			if err = json.Unmarshal([]byte(raw), &value); err != nil {
				return err
			}
			if err = fn(value); err != nil {
				return err
			}
		}
		if len(values) < batch {
			return nil
		}
		query = selectRows + " AND " + key + ">?" + order
		params = append(params[:len(args)], last, batch)
	}
}
