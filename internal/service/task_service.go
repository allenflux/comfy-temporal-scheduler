package service

import (
	"net/http"
	"time"

	"comfy-temporal-scheduler/internal/repo"
	"comfy-temporal-scheduler/internal/types"

	"github.com/gin-gonic/gin"
)

type TaskService struct {
	repo *repo.TaskRepo
}

func NewTaskService(r *repo.TaskRepo) *TaskService {
	return &TaskService{repo: r}
}

func (s *TaskService) CreateTaskHTTP(c *gin.Context) {
	var req types.ComfyTask
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	if req.TaskID == "" {
		req.TaskID = repo.GenTaskID()
	}
	if req.CreatedAt.IsZero() {
		req.CreatedAt = time.Now()
	}

	if err := types.ValidateWorkflowType(req.WorkflowType); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"code":    "UNSUPPORTED_WORKFLOW_TYPE",
			"message": err.Error(),
		})
		return
	}

	if err := s.repo.CreateTask(c.Request.Context(), req); err != nil {
		if repo.IsDuplicateTaskErr(err) {
			c.JSON(http.StatusOK, gin.H{
				"task_id": req.TaskID,
				"status":  "pending",
				"message": "task already exists",
			})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, types.CreateTaskResp{
		TaskID: req.TaskID,
		Status: "pending",
	})
}

func (s *TaskService) GetTaskHTTP(c *gin.Context) {
	taskID := c.Param("task_id")
	task, err := s.repo.GetByTaskID(c.Request.Context(), taskID)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "task not found"})
		return
	}
	c.JSON(http.StatusOK, task)
}
