package main

import (
	"background-worker/internal/config"
	"background-worker/internal/queue"
	"background-worker/internal/task"
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/google/uuid"
)

func main() {
	cfg := config.Load()
	appCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	q := queue.NewRedisQueue(
		cfg.Redis.Address,
		cfg.Redis.Password,
		cfg.Redis.DbIndex,
		cfg.Redis.Queue.QueueName,
		cfg.Redis.Queue.QueueFallbackName,
	)
	defer q.Close()

	if err := q.Ping(appCtx); err != nil {
		log.Fatal("redis ping failed:", err)
	}

	tasks := []task.Task{
		{
			ID:   uuid.NewString(),
			Type: "send_email",
			Payload: map[string]interface{}{
				"to":       "user@example.com",
				"template": "welcome",
			},
			CreatedAt: time.Now().UTC(),
		},
		{
			ID:   uuid.NewString(),
			Type: "generate_report",
			Payload: map[string]interface{}{
				"report": "daily_sales",
				"date":   time.Now().UTC().Format("2006-01-02"),
			},
			CreatedAt: time.Now().UTC(),
		},
		{
			ID:   uuid.NewString(),
			Type: "process_image",
			Payload: map[string]interface{}{
				"image_id": "img_123",
				"size":     "large",
			},
			CreatedAt: time.Now().UTC(),
		},
	}

	for _, task := range tasks {
		data, err := json.Marshal(task)
		if err != nil {
			log.Fatal(err)
		}

		if err := q.PublishTask(appCtx, string(data)); err != nil {
			log.Fatal("failed to publish task:", err)
		}

		log.Println("task submitted:", task.ID, task.Type)
	}

}
