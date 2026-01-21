package consumer

import (
	"context"

	"github.com/IBM/sarama"
)

type TestConsumer struct {
	consumer sarama.Consumer
}

func NewTestConsumer(addrs []string, cfg *sarama.Config) (*TestConsumer, error) {
	consumer, err := sarama.NewConsumer(addrs, cfg)
	if err != nil {
		return nil, err
	}
	return &TestConsumer{consumer: consumer}, nil
}

func (tc *TestConsumer) StartReading(ctx context.Context, topic string, partition int32, offset int64, out chan string) error {
	partitionConsumer, err := tc.consumer.ConsumePartition(topic, partition, offset)
	if err != nil {
		return err
	}
	defer partitionConsumer.Close()
	in := partitionConsumer.Messages()
Loop:
	for {
		select {
		case msg, ok := <-in:
			if !ok {
				break Loop
			}
			out <- string(msg.Value)
		case <-ctx.Done():
			break Loop
		}
	}
	return nil
}

func (tc *TestConsumer) StopReading() error {
	return tc.consumer.Close()
}
