package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"broker-test/internal/consumer"

	"github.com/IBM/sarama"
)

func main() {
	ctx := context.Background()
	brokers := []string{"localhost:9092"}

	cfg := sarama.NewConfig()
	cfg.Consumer.Return.Errors = true
	cfg.Consumer.Offsets.AutoCommit.Enable = true
	cfg.Consumer.Offsets.AutoCommit.Interval = time.Millisecond * 500

	group, err := sarama.NewConsumerGroup(brokers, "test-group", cfg)
	if err != nil {
		log.Fatalf("Failed to start Kafka consumer: %v", err)
	}
	defer group.Close()
	c := make(chan os.Signal, 1)
	signal.Notify(c, syscall.SIGTERM, syscall.SIGINT)
	out := make(chan string, 2)

	loggerPool := consumer.NewLoggerPool(5)
	go loggerPool.Run(out)

	topics := []string{"test-topic"}
	handler := consumer.NewTestGroup(func(key, value string) {
		out <- fmt.Sprintf("key: %s, msg: %s", key, value)
	})
	groupCtx, groupCancel := context.WithCancel(ctx)
	defer groupCancel()
	go func() {
		defer close(out)
		for {
			err := group.Consume(groupCtx, topics, handler)
			if err != nil {
				log.Printf("Consumer group exited with error: %v", err)
				break
			}
		}
	}()
	<-c
	close(c)
}
