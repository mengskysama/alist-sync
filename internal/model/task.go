package model

// TaskState uses the numeric states exposed by the AList API.
type TaskState int

const (
	TaskPending      TaskState = 0
	TaskRunning      TaskState = 1
	TaskSucceeded    TaskState = 2
	TaskCanceling    TaskState = 3
	TaskCanceled     TaskState = 4
	TaskErrored      TaskState = 5
	TaskFailing      TaskState = 6
	TaskFailed       TaskState = 7
	TaskWaitingRetry TaskState = 8
	TaskBeforeRetry  TaskState = 9
)

func (s TaskState) Terminal() bool {
	return s == TaskSucceeded || s == TaskCanceled || s == TaskFailed
}

func (s TaskState) InProgress() bool {
	switch s {
	case TaskPending, TaskRunning, TaskCanceling, TaskErrored, TaskFailing, TaskWaitingRetry, TaskBeforeRetry:
		return true
	default:
		return false
	}
}

type TaskRecord struct {
	Instance       string
	ID             string
	ActionID       string
	JobID          string
	State          TaskState
	CleanupPending bool
	Error          string
}
