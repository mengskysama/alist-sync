package model

import (
	"crypto/rand"
	"encoding/hex"
	"time"
)

// AttentionError indicates a run completed with conflicts that require manual review
// (mapped to CLI exit code 2).
type AttentionError struct{ Err error }

func (e *AttentionError) Error() string        { return e.Err.Error() }
func (e *AttentionError) Unwrap() error        { return e.Err }
func (e *AttentionError) NeedsAttention() bool { return true }

type RunState string

const (
	RunScanning  RunState = "scanning"
	RunPlanning  RunState = "planning"
	RunPreview   RunState = "preview"
	RunExecuting RunState = "executing"
	RunFinished  RunState = "finished"
	RunFailed    RunState = "failed"
)

type Object struct {
	ID       string    `json:"id"`
	Name     string    `json:"name"`
	Size     int64     `json:"size"`
	Modified time.Time `json:"modified"`
	IsDir    bool      `json:"is_dir"`
}

func ID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b[:])
}

type JobState struct {
	ID            string
	Instance      string
	Mapping       int
	PolicyVersion int
	SourceRoot    string
	SourceIsFile  bool
	TargetRoot    string
	Policy        string
}

type ScanEntry struct {
	Rel      string
	Object   Object
	Selected bool
	EmptyDir bool
}

type Entry struct {
	JobID         string
	Mapping       int
	Rel           string
	Source        Object
	TargetDeleted bool
	MissingSince  *time.Time
	DeleteDueAt   *time.Time
	PolicyVersion int
	SucceededAt   time.Time
}

func (e *Entry) MarkTargetDeleted() {
	e.TargetDeleted = true
	e.ClearMissing()
}

func (e *Entry) ClearMissing() bool {
	changed := e.MissingSince != nil || e.DeleteDueAt != nil
	e.MissingSince, e.DeleteDueAt = nil, nil
	return changed
}

// InflightCopy tracks a copy task already submitted to AList so a restart can resume polling it.
type InflightCopy struct {
	JobID     string    `json:"job_id"`
	Mapping   int       `json:"mapping"`
	Rel       string    `json:"rel"`
	TaskID    string    `json:"task_id"`
	Source    Object    `json:"source"`
	CreatedAt time.Time `json:"created_at"`
}

type Stats struct {
	Files          int   `json:"files"`
	Bytes          int64 `json:"bytes"`
	Directories    int   `json:"directories"`
	Excluded       int   `json:"excluded"`
	Skipped        int   `json:"skipped"`
	Copied         int   `json:"copied"`
	CopyPlanned    int   `json:"copy_planned"`
	MkdirPlanned   int   `json:"mkdir_planned"`
	MkdirSucceeded int   `json:"mkdir_succeeded"`
	DeletePlanned  int   `json:"delete_planned"`
	DeleteWaiting  int   `json:"delete_waiting"`
	Deleted        int   `json:"deleted"`
	Conflicts      int   `json:"conflicts"`
	Failed         int   `json:"failed"`
}

type Run struct {
	ID              string     `json:"id"`
	JobID           string     `json:"job_id"`
	Mapping         int        `json:"mapping"`
	State           RunState   `json:"state"`
	Preview         bool       `json:"preview"`
	Config          any        `json:"config"`
	StartedAt       time.Time  `json:"started_at"`
	ScanCompletedAt *time.Time `json:"scan_completed_at,omitempty"`
	PlanCompletedAt *time.Time `json:"plan_completed_at,omitempty"`
	EndedAt         *time.Time `json:"ended_at,omitempty"`
	Stats           Stats      `json:"stats"`
	Error           string     `json:"error,omitempty"`
}
