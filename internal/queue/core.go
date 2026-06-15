package queue

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

type RedisQueue struct {
	client    *redis.Client
	queueName string
	dlqName   string
}

func NewRedisQueue(addr string, password string, database int, queueName string, dlqName string) *RedisQueue {
	client := redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: password,
		DB:       database,
	})

	return &RedisQueue{
		client:    client,
		queueName: queueName,
		dlqName:   dlqName,
	}
}

// Ping-Pong
func (q *RedisQueue) Ping(ctx context.Context) error {
	return q.client.Ping(ctx).Err()
}

func (q *RedisQueue) Close() error {
	return q.client.Close()
}

// Publishing
func (q *RedisQueue) PublishTask(ctx context.Context, taskJSON string) error {
	return q.client.LPush(ctx, q.queueName, taskJSON).Err()
}

func (q *RedisQueue) PublishToDLQ(ctx context.Context, taskJSON string) error {
	return q.client.LPush(ctx, q.dlqName, taskJSON).Err()
}

// Consuming
func (q *RedisQueue) ConsumeTask(ctx context.Context, qGetTimeout time.Duration) (string, error) {
	result, err := q.client.BRPop(ctx, qGetTimeout, q.queueName).Result()
	if err != nil {
		return "", err
	}
	return result[1], nil
}
