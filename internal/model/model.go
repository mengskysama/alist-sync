package model

import (
	"crypto/rand"
	"encoding/hex"
	"time"
)

// AttentionError indicates a run completed with conflicts or uncertain items
// that require manual review (mapped to CLI exit code 2).
type AttentionError struct{ Err error }

func (e *AttentionError) Error() string        { return e.Err.Error() }
func (e *AttentionError) Unwrap() error        { return e.Err }
func (e *AttentionError) NeedsAttention() bool { return true }

type ActionKind string

const (
	ActionCopy   ActionKind = "copy"
	ActionMkdir  ActionKind = "mkdir"
	ActionDelete ActionKind = "delete"
)

type ActionPhase string

const (
	PhasePlanned     ActionPhase = "planned"
	PhaseSubmitting  ActionPhase = "submitting"
	PhaseCopying     ActionPhase = "copying"
	PhaseRetryWait   ActionPhase = "retry_wait"
	PhaseSucceeded   ActionPhase = "succeeded"
	PhaseDeleteWait  ActionPhase = "delete_wait"
	PhaseDeleteReady ActionPhase = "delete_ready"
	PhaseDeleting    ActionPhase = "deleting"
	PhaseDeleted     ActionPhase = "deleted"
	PhaseCanceled    ActionPhase = "canceled"
	PhaseFailed      ActionPhase = "failed"
	PhaseConflict    ActionPhase = "conflict"
	PhaseUncertain   ActionPhase = "uncertain"
)

type RunState string

const (
	RunScanning  RunState = "scanning"
	RunPlanning  RunState = "planning"
	RunReady     RunState = "ready"
	RunPreview   RunState = "preview"
	RunExecuting RunState = "executing"
	RunFinished  RunState = "finished"
	RunFailed    RunState = "failed"
)

type ScanSide string

const (
	SideSource ScanSide = "source"
	SideTarget ScanSide = "target"
)

type Object struct {
	ID       string    `json:"id"`
	Name     string    `json:"name"`
	Size     int64     `json:"size"`
	Modified time.Time `json:"modified"`
	IsDir    bool      `json:"is_dir"`
}

func (o Object) SameTarget(other Object) bool {
	return o.ID != "" && o.ID == other.ID &&
		o.Size == other.Size && o.Modified.Equal(other.Modified) && o.IsDir == other.IsDir
}

// BindTarget is used only by a later full scan, never by the transfer loop.
func (e *Entry) BindTarget(observed Object) bool {
	if !e.TargetPending || observed.IsDir || observed.ID == "" || observed.Size != e.Source.Size {
		return false
	}
	e.Target = observed
	e.TargetPending = false
	return true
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
	Target        Object
	TargetPending bool
	TargetDeleted bool
	MissingSince  *time.Time
	DeleteDueAt   *time.Time
	PolicyVersion int
	SucceededAt   time.Time
}

func (e *Entry) MarkTargetDeleted() {
	e.TargetDeleted = true
	e.TargetPending = false
	e.ClearMissing()
}

func (e *Entry) ClearMissing() bool {
	changed := e.MissingSince != nil || e.DeleteDueAt != nil
	e.MissingSince, e.DeleteDueAt = nil, nil
	return changed
}

type Action struct {
	ID            string
	JobID         string
	Mapping       int
	RunID         string
	Kind          ActionKind
	Rel           string
	Reason        string
	Source        Object
	OldTarget     *Object
	TaskID        string
	Phase         ActionPhase
	ResumePhase   ActionPhase
	Attempts      int
	RetryAt       *time.Time `json:",omitempty"`
	PolicyVersion int
	Error         string
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

func (a *Action) IsPendingDeletion() bool {
	return a != nil && a.Kind == ActionDelete && (a.Phase == PhaseDeleteWait || a.Phase == PhaseDeleteReady)
}

type Stats struct {
	TaskCleanupPending int   `json:"task_cleanup_pending"`
	Files              int   `json:"files"`
	Bytes              int64 `json:"bytes"`
	Directories        int   `json:"directories"`
	Excluded           int   `json:"excluded"`
	Skipped            int   `json:"skipped"`
	Copied             int   `json:"copied"`
	CopyPlanned        int   `json:"copy_planned"`
	MkdirPlanned       int   `json:"mkdir_planned"`
	MkdirSucceeded     int   `json:"mkdir_succeeded"`
	DeletePlanned      int   `json:"delete_planned"`
	DeleteWaiting      int   `json:"delete_waiting"`
	Deleted            int   `json:"deleted"`
	Conflicts          int   `json:"conflicts"`
	Failed             int   `json:"failed"`
	Uncertain          int   `json:"uncertain"`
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
