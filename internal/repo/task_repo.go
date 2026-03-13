package repo

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"comfy-temporal-scheduler/internal/model"
	"comfy-temporal-scheduler/internal/types"

	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type TaskRepo struct {
	db *gorm.DB
}

func NewTaskRepo(db *gorm.DB) *TaskRepo {
	return &TaskRepo{db: db}
}

func GenTaskID() string {
	return uuid.NewString()
}

func IsDuplicateTaskErr(err error) bool {
	return errors.Is(err, gorm.ErrDuplicatedKey)
}

func (r *TaskRepo) CreateTask(ctx context.Context, task types.ComfyTask) error {
	if task.TaskID == "" {
		task.TaskID = GenTaskID()
	}
	if task.CreatedAt.IsZero() {
		task.CreatedAt = time.Now()
	}

	b, err := json.Marshal(task)
	if err != nil {
		return err
	}

	row := &model.DispatchTask{
		TaskID:             task.TaskID,
		Status:             model.TaskStatusPending,
		Priority:           task.Priority,
		Payload:            string(b),
		MaxScheduleAttempt: 20,
	}

	return r.db.WithContext(ctx).Create(row).Error
}

func (r *TaskRepo) GetByTaskID(ctx context.Context, taskID string) (*model.DispatchTask, error) {
	var row model.DispatchTask
	err := r.db.WithContext(ctx).Where("task_id = ?", taskID).First(&row).Error
	if err != nil {
		return nil, err
	}
	return &row, nil
}

func (r *TaskRepo) FetchAndMarkDispatching(ctx context.Context, limit int) ([]model.DispatchTask, error) {
	var tasks []model.DispatchTask

	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		err := tx.
			Clauses(clause.Locking{
				Strength: "UPDATE",
				Options:  "SKIP LOCKED",
			}).
			Where(
				tx.Where("status = ?", model.TaskStatusPending).
					Or("status = ? AND next_retry_at IS NOT NULL AND next_retry_at <= ?", model.TaskStatusFailedRetryable, time.Now()),
			).
			Order("priority DESC").
			Order("created_at ASC").
			Limit(limit).
			Find(&tasks).Error
		if err != nil {
			return err
		}

		if len(tasks) == 0 {
			return nil
		}

		ids := make([]uint64, 0, len(tasks))
		now := time.Now()
		for _, t := range tasks {
			ids = append(ids, t.ID)
		}

		return tx.Model(&model.DispatchTask{}).
			Where("id IN ?", ids).
			Updates(map[string]any{
				"status":              model.TaskStatusDispatching,
				"dispatch_started_at": now,
			}).Error
	})

	return tasks, err
}

func (r *TaskRepo) MarkScheduled(ctx context.Context, taskID, workflowID, runID, node string) error {
	now := time.Now()
	return r.db.WithContext(ctx).
		Model(&model.DispatchTask{}).
		Where("task_id = ?", taskID).
		Updates(map[string]any{
			"status":               model.TaskStatusScheduled,
			"workflow_id":          workflowID,
			"run_id":               runID,
			"assigned_node":        node,
			"dispatch_finished_at": now,
		}).Error
}

func (r *TaskRepo) MarkRunning(ctx context.Context, taskID, node string) error {
	return r.db.WithContext(ctx).
		Model(&model.DispatchTask{}).
		Where("task_id = ?", taskID).
		Updates(map[string]any{
			"status":        model.TaskStatusRunning,
			"assigned_node": node,
		}).Error
}

func (r *TaskRepo) MarkSuccess(ctx context.Context, taskID, node string) error {
	now := time.Now()
	return r.db.WithContext(ctx).
		Model(&model.DispatchTask{}).
		Where("task_id = ?", taskID).
		Updates(map[string]any{
			"status":        model.TaskStatusSuccess,
			"assigned_node": node,
			"finished_at":   now,
		}).Error
}

func (r *TaskRepo) MarkDispatchFailed(
	ctx context.Context,
	taskID string,
	errCode string,
	errMsg string,
	nextRetryAt time.Time,
	attemptNo int,
	final bool,
) error {
	status := model.TaskStatusFailedRetryable
	if final {
		status = model.TaskStatusFailedFinal
	}

	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Model(&model.DispatchTask{}).
			Where("task_id = ?", taskID).
			Updates(map[string]any{
				"status":               status,
				"schedule_attempt":     gorm.Expr("schedule_attempt + 1"),
				"last_error_code":      errCode,
				"last_error":           errMsg,
				"next_retry_at":        nextRetryAt,
				"dispatch_finished_at": time.Now(),
			}).Error; err != nil {
			return err
		}

		return tx.Create(&model.DispatchAttempt{
			TaskID:       taskID,
			AttemptNo:    attemptNo,
			Status:       status,
			ErrorCode:    errCode,
			ErrorMessage: errMsg,
		}).Error
	})
}
