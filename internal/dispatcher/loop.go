package dispatcher

import (
	"context"
	"log"
	"time"

	"comfy-temporal-scheduler/internal/service"
)

type Loop struct {
	svc          *service.SchedulerService
	pollInterval time.Duration
	batchSize    int
}

func NewLoop(svc *service.SchedulerService, pollInterval time.Duration, batchSize int) *Loop {
	return &Loop{
		svc:          svc,
		pollInterval: pollInterval,
		batchSize:    batchSize,
	}
}

func (l *Loop) Start(ctx context.Context) {
	ticker := time.NewTicker(l.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := l.svc.DispatchBatch(ctx, l.batchSize); err != nil {
				log.Printf("dispatch batch failed: %v", err)
			}
		}
	}
}
