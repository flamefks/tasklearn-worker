package main

import (
	"background-worker/internal/config"
	"background-worker/internal/queue"
	"background-worker/internal/worker"
	"context"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
)

func main() {
	cfg := config.Load()
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: cfg.LogLevel,
	}))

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

	logger.Info(
		"redis queue connected",
		"redis_addr", cfg.Redis.Address,
		"queue", cfg.Redis.Queue.QueueName,
		"dlq", cfg.Redis.Queue.QueueFallbackName,
	)

	var wg sync.WaitGroup
	for i := 0; i < cfg.MaxParallelWorkers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()

			w := worker.New(logger.With("worker_id", workerID), q, cfg.Redis.Queue.QueueGetTimeout,
				cfg.Redis.Queue.MaxTaskAttempts)

			if err := w.Run(appCtx); err != nil && appCtx.Err() == nil {
				logger.Error("worker exited with error", "worker_id", workerID, "error", err)
				stop()
			}
		}(i + 1)
	}

	<-appCtx.Done()
	logger.Info("shutdown signal received")
	wg.Wait()
	logger.Info("All workers stopped")
}
