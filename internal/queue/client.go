package queue

import "github.com/hibiken/asynq"

func NewClient(redisOpt asynq.RedisClientOpt) *asynq.Client {
	return asynq.NewClient(redisOpt)
}
