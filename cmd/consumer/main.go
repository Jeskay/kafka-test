package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"broker-test/internal/consumer"

	"github.com/IBM/sarama"
)

func main() {
	brokers := []string{"localhost:9092"}

	cfg := sarama.NewConfig()
	testConsumer, err := consumer.NewTestConsumer(brokers, cfg)
	if err != nil {
		log.Fatalf("Failed to start Kafka consumer: %v", err)
	}
	c := make(chan os.Signal, 1)
	signal.Notify(c, syscall.SIGTERM, syscall.SIGINT)
	out := make(chan string, 10)
	go func() {
		for message := range out {
			log.Printf("Received message: %s", message)
		}
	}()
	go func() {
		defer close(out)
		err = testConsumer.StartReading(context.Background(), "test-topic", 0, sarama.OffsetOldest, out)
		if err != nil {
			log.Printf("reading failed: %v", err)
		}
	}()
	<-c
	if err := testConsumer.StopReading(); err != nil {
		log.Printf("failed to shutdown: %v", err)
	}
}
