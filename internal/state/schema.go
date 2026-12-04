package state

import "fmt"

const schemaVersion = 4

const schemaDDL = `
CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY,data TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS runs(id TEXT PRIMARY KEY,job_id TEXT NOT NULL,state TEXT NOT NULL,created TEXT NOT NULL,data TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS entries(job_id TEXT NOT NULL,mapping INTEGER NOT NULL,rel TEXT NOT NULL,data TEXT NOT NULL,PRIMARY KEY(job_id,mapping,rel));
CREATE TABLE IF NOT EXISTS inflight_copies(job_id TEXT NOT NULL,mapping INTEGER NOT NULL,rel TEXT NOT NULL,created TEXT NOT NULL,data TEXT NOT NULL,PRIMARY KEY(job_id,mapping,rel));`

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
