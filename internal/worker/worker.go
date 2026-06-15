package worker

import (
	"background-worker/internal/task"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	ErrUnknownTaskType = errors.New("unexpected task type")
)

type Queue interface {
	ConsumeTask(ctx context.Context, qGetTimeout time.Duration) (string, error)
	PublishTask(ctx context.Context, taskJSON string) error
	PublishToDLQ(ctx context.Context, taskJSON string) error
}

type Worker struct {
	logger          *slog.Logger
	queue           Queue
	queueGetTimeout time.Duration
	maxAttempts     int
}

func New(logger *slog.Logger, queue Queue, queueGetTimeout time.Duration, maxAttempts int) *Worker {
	if logger == nil {
		logger = slog.Default()
	}
	if maxAttempts < 1 {
		maxAttempts = 1
	}

	return &Worker{
		logger:          logger,
		queue:           queue,
		queueGetTimeout: queueGetTimeout,
		maxAttempts:     maxAttempts,
	}
}

func (w *Worker) Run(ctx context.Context) error {
	w.logger.Info("worker started", "queue_timeout", w.queueGetTimeout, "max_attempts", w.maxAttempts)

	for {
		select {
		case <-ctx.Done():
			w.logger.Info("worker stopped")
			return ctx.Err()
		default:
		}

		taskJSON, err := w.queue.ConsumeTask(ctx, w.queueGetTimeout)
		if err != nil {
			if errors.Is(err, redis.Nil) {
				continue
			}
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			w.logger.Error("failed to consume task", "error", err)
			continue
		}

		w.processTask(ctx, taskJSON)
	}
}

func (w *Worker) processTask(ctx context.Context, taskJSON string) {
	var task task.Task
	if err := json.Unmarshal([]byte(taskJSON), &task); err != nil {
		w.logger.Error("failed to decode task", "error", err, "raw_task", taskJSON)
		if dlqErr := w.queue.PublishToDLQ(ctx, taskJSON); dlqErr != nil {
			w.logger.Error("failed to move malformed task to dead-letter queue", "error", dlqErr)
		}
		return
	}

	startedAt := time.Now()
	w.logger.Info("task received", "task_id", task.ID, "type", task.Type, "attempt", task.Attempts+1)

	if err := w.HandleTask(task); err != nil {
		w.logger.Error("task failed", "task_id", task.ID, "type", task.Type, "duration", time.Since(startedAt), "error", err)
		w.handleFailure(ctx, task)
		return
	}

	w.logger.Info("task completed", "task_id", task.ID, "type", task.Type, "duration", time.Since(startedAt))
}

func (w *Worker) handleFailure(ctx context.Context, failedTask task.Task) {
	failedTask.Attempts++

	data, err := json.Marshal(failedTask)
	if err != nil {
		w.logger.Error("failed to encode failed task", "task_id", failedTask.ID, "error", err)
		return
	}

	if failedTask.Attempts >= w.maxAttempts || failedTask.Type == "" {
		if err := w.queue.PublishToDLQ(ctx, string(data)); err != nil {
			w.logger.Error("failed to publish task to dead-letter queue", "task_id", failedTask.ID, "error", err)
			return
		}
		w.logger.Warn("task moved to dead-letter queue", "task_id", failedTask.ID, "attempts", failedTask.Attempts)
		return
	}

	if err := w.queue.PublishTask(ctx, string(data)); err != nil {
		w.logger.Error("failed to requeue task", "task_id", failedTask.ID, "error", err)
		return
	}
	w.logger.Warn("task requeued", "task_id", failedTask.ID, "attempts", failedTask.Attempts)
}

func (w *Worker) HandleTask(task task.Task) error {
	w.logger.Info("Handling task", "task_id", task.ID, "type", task.Type, "payload", task.Payload)
	switch task.Type {
	case "send_email":
		return w.SendEmailHandler(&task)
	case "generate_report":
		return w.GenerateReportHandler(&task)
	case "process_image":
		return w.ProcessImageHandler(&task)
	default:
		return ErrUnknownTaskType
	}
}

func (w *Worker) SendEmailHandler(task *task.Task) error {
	w.logger.Info("sending email simulation", "task_id", task.ID)
	time.Sleep(2 * time.Second)
	return nil
}

func (w *Worker) GenerateReportHandler(task *task.Task) error {
	w.logger.Info("generating report simulation", "task_id", task.ID)
	time.Sleep(4 * time.Second)
	return nil
}

func (w *Worker) ProcessImageHandler(task *task.Task) error {
	w.logger.Info("processing image simulation", "task_id", task.ID)
	time.Sleep(3 * time.Second)
	return nil
}
