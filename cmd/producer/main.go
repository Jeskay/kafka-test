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
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Producer.Return.Successes = true

	addrs := []string{"localhost:9092"}
	err := clusterSetup(config, addrs)
	if err != nil {
		log.Fatalf("failed to setup cluster: %v", err)
	}

	testProd, err := producer.NewTestProducer(addrs, config)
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
		if err := testProd.StartSending(ctx, data, "key-1", "test-topic"); err != nil {
			log.Printf("sending interrupted: %v", err)
		}
	}()
	<-c
	if err := testProd.StopSending(); err != nil {
		log.Printf("finished with error: %v", err)
	}
	close(c)
}

func clusterSetup(cfg *sarama.Config, addrs []string) error {
	admin, err := sarama.NewClusterAdmin(addrs, cfg)
	if err != nil {
		return err
	}
	defer admin.Close()
	topicDetails := &sarama.TopicDetail{
		NumPartitions:     3,
		ReplicationFactor: 1,
	}
	topicName := "test-topic"
	topics, err := admin.ListTopics()
	if err != nil {
		return err
	}
	if _, ok := topics[topicName]; ok {
			return nil
	}
	return admin.CreateTopic(topicName, topicDetails, false)
}
