package state

import "fmt"

const schemaVersion = 3

const schemaDDL = `
CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY,data TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS runs(id TEXT PRIMARY KEY,job_id TEXT NOT NULL,state TEXT NOT NULL,created TEXT NOT NULL,data TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS scan_entries(run_id TEXT NOT NULL,endpoint TEXT NOT NULL,rel TEXT NOT NULL,data TEXT NOT NULL,PRIMARY KEY(run_id,endpoint,rel));
CREATE TABLE IF NOT EXISTS entries(job_id TEXT NOT NULL,mapping INTEGER NOT NULL,rel TEXT NOT NULL,data TEXT NOT NULL,PRIMARY KEY(job_id,mapping,rel));
CREATE TABLE IF NOT EXISTS actions(id TEXT PRIMARY KEY,job_id TEXT NOT NULL,mapping INTEGER NOT NULL,run_id TEXT NOT NULL,rel TEXT NOT NULL,kind TEXT NOT NULL,phase TEXT NOT NULL,created TEXT NOT NULL,data TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS actions_scope ON actions(job_id,mapping,rel);
CREATE TABLE IF NOT EXISTS alist_tasks(instance TEXT NOT NULL,id TEXT NOT NULL,job_id TEXT NOT NULL,cleanup_pending INTEGER NOT NULL,data TEXT NOT NULL,PRIMARY KEY(instance,id));
CREATE INDEX IF NOT EXISTS alist_tasks_cleanup ON alist_tasks(job_id,instance,id) WHERE cleanup_pending=1;
CREATE UNIQUE INDEX IF NOT EXISTS actions_active ON actions(job_id,mapping,rel) WHERE ` + activeAction + `;`

func (s *Store) ensureSchema() error {
	var version int
	var hasObjects bool
	const query = "SELECT user_version, EXISTS(SELECT 1 FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*') FROM pragma_user_version"
	if err := s.q.QueryRow(query).Scan(&version, &hasObjects); err != nil {
		return err
	}
	if version == schemaVersion {
		return nil
	}
	if version != 0 || hasObjects {
		return fmt.Errorf("unsupported state schema version %d (expected %d)", version, schemaVersion)
	}
	return s.Transaction(func(tx *Store) error {
		if _, err := tx.q.Exec(schemaDDL); err != nil {
			return err
		}
		_, err := tx.q.Exec(fmt.Sprintf("PRAGMA user_version=%d", schemaVersion))
		return err
	})
}
