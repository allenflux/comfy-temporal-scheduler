package server

import (
	"net/http"

	"comfy-temporal-scheduler/internal/config"
	"comfy-temporal-scheduler/internal/service"

	"github.com/gin-gonic/gin"
)

func NewHTTPServer(cfg config.Config, taskSvc *service.TaskService) *http.Server {
	r := gin.New()
	r.Use(gin.Recovery(), gin.Logger())

	// 限制请求体大小
	r.Use(func(c *gin.Context) {
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, cfg.APIService.MaxBodyBytes)
		c.Next()
	})

	r.POST("/api/tasks", taskSvc.CreateTaskHTTP)
	r.GET("/api/tasks/:task_id", taskSvc.GetTaskHTTP)

	return &http.Server{
		Addr:         cfg.APIService.Addr,
		Handler:      r,
		ReadTimeout:  cfg.APIService.ReadTimeout,
		WriteTimeout: cfg.APIService.WriteTimeout,
		IdleTimeout:  cfg.APIService.IdleTimeout,
	}
}
