package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"broker-test/internal/producer"

	"github.com/IBM/sarama"
)

func main() {
	config := sarama.NewConfig()
	config.Producer.Return.Successes = true
	config.Producer.Retry.Max = 5

	testProd, err := producer.NewTestProducer([]string{"localhost:9092"}, config)
	if err != nil {
		log.Fatalf("failed to create producer: %v", err)
	}
	ctx := context.Background()
	c := make(chan os.Signal, 1)
	signal.Notify(c, syscall.SIGTERM, syscall.SIGINT)
	data := make(chan string, 10)
	go func() {
		for i := range 10 {
			data <- fmt.Sprintf("message%d", i)
		}
	}()
	go func() {
		if err := testProd.StartSending(ctx, data, "test-topic"); err != nil {
			log.Printf("sending interrupted: %v", err)
		}
	}()
	<-c
	if err := testProd.StopSending(); err != nil {
		log.Printf("finished with error: %v", err)
	}
}
