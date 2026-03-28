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
		WorkflowType:       task.WorkflowType,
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

type WorkflowTypeCount struct {
	WorkflowType string
	Count        int64
}

func (r *TaskRepo) PickNextRetryableWorkflowType(ctx context.Context) (string, error) {
	var row WorkflowTypeCount

	err := r.db.WithContext(ctx).
		Model(&model.DispatchTask{}).
		Select("workflow_type, count(*) as count").
		Where(
			r.db.Where("status = ?", model.TaskStatusPending).
				Or("status = ? AND next_retry_at IS NOT NULL AND next_retry_at <= ?", model.TaskStatusFailedRetryable, time.Now()),
		).
		Group("workflow_type").
		Order("count(*) DESC").
		Limit(1).
		Scan(&row).Error

	if err != nil {
		return "", err
	}
	return row.WorkflowType, nil
}

func (r *TaskRepo) FetchAndMarkDispatchingByWorkflowType(
	ctx context.Context,
	workflowType string,
	limit int,
) ([]model.DispatchTask, error) {
	if limit <= 0 {
		limit = 1
	}

	var tasks []model.DispatchTask

	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		now := time.Now()

		// 1. 先把符合条件的任务锁出来
		err := tx.
			Clauses(clause.Locking{
				Strength: "UPDATE",
				Options:  "SKIP LOCKED",
			}).
			Where("workflow_type = ?", workflowType).
			Where(
				tx.Where("status = ?", model.TaskStatusPending).
					Or("status = ? AND next_retry_at IS NOT NULL AND next_retry_at <= ?", model.TaskStatusFailedRetryable, now),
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

		// 2. 批量更新成 dispatching
		ids := make([]uint64, 0, len(tasks))
		for _, t := range tasks {
			ids = append(ids, t.ID)
		}

		err = tx.Model(&model.DispatchTask{}).
			Where("id IN ?", ids).
			Updates(map[string]any{
				"status":              model.TaskStatusDispatching,
				"dispatch_started_at": now,
				"updated_at":          now,
			}).Error
		if err != nil {
			return err
		}

		// 3. 把内存里的 tasks 状态也同步一下，方便调用方直接用
		for i := range tasks {
			tasks[i].Status = model.TaskStatusDispatching
			tasks[i].DispatchStartedAt = &now
			tasks[i].UpdatedAt = now
		}

		return nil
	})

	return tasks, err
}

// 返回值：
// - workflowType
// - borrowedRetry: 是否是“提前借用 retry 窗口”选出来的

func (r *TaskRepo) PickNextRetryableWorkflowTypeWithLead(ctx context.Context, lead time.Duration) (string, bool, error) {
	now := time.Now()

	type row struct {
		WorkflowType string
	}

	// 1) 先挑“正常可发”的：
	// - pending
	// - failed_retryable 且 next_retry_at 已到时间
	var normal row
	err := r.db.WithContext(ctx).
		Model(&model.DispatchTask{}).
		Select("workflow_type").
		Where(`
			(status = ?) OR
			(status = ? AND next_retry_at IS NOT NULL AND next_retry_at <= ?)
		`, model.TaskStatusPending, model.TaskStatusFailedRetryable, now).
		Order("priority DESC").
		Order("created_at ASC").
		Limit(1).
		Scan(&normal).Error
	if err != nil {
		return "", false, err
	}
	if normal.WorkflowType != "" {
		return normal.WorkflowType, false, nil
	}

	// 2) 没有正常可发任务时，才提前借用一小段 retry 窗口
	if lead <= 0 {
		return "", false, nil
	}

	borrowUntil := now.Add(lead)

	var early row
	err = r.db.WithContext(ctx).
		Model(&model.DispatchTask{}).
		Select("workflow_type").
		Where("status = ?", model.TaskStatusFailedRetryable).
		Where("next_retry_at IS NOT NULL AND next_retry_at > ? AND next_retry_at <= ?", now, borrowUntil).
		Order("next_retry_at ASC").
		Order("priority DESC").
		Order("created_at ASC").
		Limit(1).
		Scan(&early).Error
	if err != nil {
		return "", false, err
	}
	if early.WorkflowType != "" {
		return early.WorkflowType, true, nil
	}

	return "", false, nil
}

// lead > 0 时：
// 只有“正常可发任务一个都没有”，才允许提前拿一小段 failed_retryable。

func (r *TaskRepo) FetchAndMarkDispatchingByWorkflowTypeWithLead(ctx context.Context, workflowType string, limit int, lead time.Duration) ([]model.DispatchTask, error) {
	if workflowType == "" || limit <= 0 {
		return nil, nil
	}

	now := time.Now()
	borrowUntil := now.Add(lead)

	var picked []model.DispatchTask

	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// 1) 先拿正常可发任务：
		// - pending
		// - 已到点的 failed_retryable
		if err := tx.
			Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}).
			Model(&model.DispatchTask{}).
			Where("workflow_type = ?", workflowType).
			Where(`
				(status = ?) OR
				(status = ? AND next_retry_at IS NOT NULL AND next_retry_at <= ?)
			`, model.TaskStatusPending, model.TaskStatusFailedRetryable, now).
			Order("priority DESC").
			Order("created_at ASC").
			Limit(limit).
			Find(&picked).Error; err != nil {
			return err
		}

		// 2) 只有当正常可发任务一个都没有时，才提前借用 retryable
		if len(picked) == 0 && lead > 0 {
			if err := tx.
				Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}).
				Model(&model.DispatchTask{}).
				Where("workflow_type = ?", workflowType).
				Where("status = ?", model.TaskStatusFailedRetryable).
				Where("next_retry_at IS NOT NULL AND next_retry_at > ? AND next_retry_at <= ?", now, borrowUntil).
				Order("next_retry_at ASC").
				Order("priority DESC").
				Order("created_at ASC").
				Limit(limit).
				Find(&picked).Error; err != nil {
				return err
			}
		}

		if len(picked) == 0 {
			return nil
		}

		ids := make([]uint64, 0, len(picked))
		for _, rec := range picked {
			ids = append(ids, rec.ID)
		}

		return tx.Model(&model.DispatchTask{}).
			Where("id IN ?", ids).
			Updates(map[string]any{
				"status":              model.TaskStatusDispatching,
				"dispatch_started_at": now,
				"updated_at":          now,
			}).Error
	})

	if err != nil {
		return nil, err
	}

	return picked, nil
}

// in-flight 统计：
// 1. dispatching / scheduled / running 都算
// 2. 下一批“很快要到时间”的 failed_retryable 也算，避免 dispatcher 又继续猛发

func (r *TaskRepo) CountInFlightByWorkflowType(ctx context.Context, workflowType string, retryLead time.Duration) (int, error) {
	if workflowType == "" {
		return 0, nil
	}

	now := time.Now()
	borrowUntil := now.Add(retryLead)

	var count int64
	err := r.db.WithContext(ctx).
		Model(&model.DispatchTask{}).
		Where("workflow_type = ?", workflowType).
		Where(
			r.db.Where("status IN ?", []string{
				model.TaskStatusDispatching,
				model.TaskStatusScheduled,
				model.TaskStatusRunning,
			}).Or(
				"status = ? AND next_retry_at IS NOT NULL AND next_retry_at <= ?",
				model.TaskStatusFailedRetryable,
				borrowUntil,
			),
		).
		Count(&count).Error
	if err != nil {
		return 0, err
	}

	return int(count), nil
}

// 这一步是防止 dispatching 漏发：
// 本轮抓出来但没真正发出去的任务，结束时回滚到 pending。

func (r *TaskRepo) RequeueStillDispatchingTasks(ctx context.Context, taskIDs []string) error {
	if len(taskIDs) == 0 {
		return nil
	}

	now := time.Now()
	return r.db.WithContext(ctx).
		Model(&model.DispatchTask{}).
		Where("task_id IN ?", taskIDs).
		Where("status = ?", model.TaskStatusDispatching).
		Updates(map[string]any{
			"status":              model.TaskStatusPending,
			"dispatch_started_at": nil,
			"updated_at":          now,
		}).Error
}
