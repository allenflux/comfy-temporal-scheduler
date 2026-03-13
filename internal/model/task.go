package model

import "time"

const (
	TaskStatusPending         = "pending"
	TaskStatusDispatching     = "dispatching"
	TaskStatusScheduled       = "scheduled"
	TaskStatusRunning         = "running"
	TaskStatusSuccess         = "success"
	TaskStatusFailedRetryable = "failed_retryable"
	TaskStatusFailedFinal     = "failed_final"
)

type DispatchTask struct {
	ID                 uint64     `gorm:"primaryKey;autoIncrement"`
	TaskID             string     `gorm:"type:varchar(64);not null;uniqueIndex:uk_task_id"`
	WorkflowType       string     `gorm:"column:workflow_type;type:varchar(64);not null;default:'';index:idx_workflow_type_status,priority:1;index:idx_workflow_type_retry,priority:1"`
	Status             string     `gorm:"type:varchar(32);not null;index:idx_status_priority_created,priority:1;index:idx_status_retry,priority:1"`
	Priority           int        `gorm:"not null;default:0;index:idx_status_priority_created,priority:2,sort:desc"`
	Payload            string     `gorm:"type:longtext;not null"`
	AssignedNode       string     `gorm:"type:varchar(128);not null;default:'';index"`
	WorkflowID         string     `gorm:"type:varchar(128);not null;default:'';index"`
	RunID              string     `gorm:"type:varchar(128);not null;default:''"`
	ScheduleAttempt    int        `gorm:"not null;default:0"`
	MaxScheduleAttempt int        `gorm:"not null;default:20"`
	LastError          string     `gorm:"type:varchar(1000);not null;default:''"`
	LastErrorCode      string     `gorm:"type:varchar(128);not null;default:''"`
	NextRetryAt        *time.Time `gorm:"index:idx_status_retry,priority:2"`

	CreatedAt          time.Time
	UpdatedAt          time.Time
	DispatchStartedAt  *time.Time
	DispatchFinishedAt *time.Time
	FinishedAt         *time.Time
}

func (DispatchTask) TableName() string {
	return "comfy_dispatch_task"
}

type DispatchAttempt struct {
	ID           uint64    `gorm:"primaryKey;autoIncrement"`
	TaskID       string    `gorm:"type:varchar(64);not null;index:idx_task_id_attempt,priority:1"`
	AttemptNo    int       `gorm:"not null;index:idx_task_id_attempt,priority:2"`
	Status       string    `gorm:"type:varchar(32);not null"`
	AssignedNode string    `gorm:"type:varchar(128);not null;default:''"`
	ErrorCode    string    `gorm:"type:varchar(128);not null;default:''"`
	ErrorMessage string    `gorm:"type:varchar(2000);not null;default:''"`
	CreatedAt    time.Time `gorm:"index"`
}

func (DispatchAttempt) TableName() string {
	return "comfy_dispatch_attempt"
}
