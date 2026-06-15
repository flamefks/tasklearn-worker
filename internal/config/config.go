package config

import (
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

type QueueParams struct {
	QueueName         string
	QueueFallbackName string
	QueueGetTimeout   time.Duration
	MaxTaskAttempts   int
}

type RedisParams struct {
	Address  string
	Password string
	DbIndex  int
	Queue    QueueParams
}

type Config struct {
	MaxParallelWorkers int
	Redis              RedisParams
	LogLevel           slog.Level
}

func Load() Config {
	return Config{
		MaxParallelWorkers: getEnvInt("WORKER_MAX_PARALLEL", 4),
		LogLevel:           getEnvLogLevel("LOG_LEVEL", slog.LevelInfo),
		Redis: RedisParams{
			Address:  getEnv("REDIS_ADDR", "localhost:6379"),
			Password: getEnv("REDIS_PASSWORD", ""),
			DbIndex:  getEnvInt("REDIS_DB", 0),
			Queue: QueueParams{
				QueueName:         getEnv("QUEUE_NAME", "tasks"),
				QueueFallbackName: getEnv("QUEUE_DLQ_NAME", "tasks:dlq"),
				QueueGetTimeout:   getEnvDuration("QUEUE_GET_TIMEOUT", 5*time.Second),
				MaxTaskAttempts:   getEnvInt("TASK_MAX_ATTEMPTS", 3),
			},
		},
	}
}

func getEnv(key string, fallback string) string {
	if value, ok := os.LookupEnv(key); ok {
		return value
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	raw, ok := os.LookupEnv(key)
	if !ok {
		return fallback
	}

	value, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}
	return value
}

func getEnvDuration(key string, fallback time.Duration) time.Duration {
	raw, ok := os.LookupEnv(key)
	if !ok {
		return fallback
	}

	value, err := time.ParseDuration(raw)
	if err != nil {
		return fallback
	}
	return value
}

func getEnvLogLevel(key string, fallback slog.Level) slog.Level {
	switch strings.ToLower(getEnv(key, "")) {
	case "debug":
		return slog.LevelDebug
	case "info":
		return slog.LevelInfo
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return fallback
	}
}
