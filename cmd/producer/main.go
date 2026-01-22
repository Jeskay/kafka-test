package main

import (
	"context"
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
	data := make(chan string, 5)

	generatorPool := producer.NewGeneratorPool(3)
	go generatorPool.Run(50, data)

	go func() {
		if err := testProd.StartSending(ctx, data, "test-topic"); err != nil {
			log.Printf("sending interrupted: %v", err)
		}
	}()
	<-c
	if err := testProd.StopSending(); err != nil {
		log.Printf("finished with error: %v", err)
	}
	close(c)
}
