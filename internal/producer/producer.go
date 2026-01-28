package producer

import (
	"context"

	"github.com/IBM/sarama"
)

type TestProducer struct {
	prod sarama.AsyncProducer
}

func NewTestProducer(addrs []string, cfg *sarama.Config) (*TestProducer, error) {
	prod, err := sarama.NewAsyncProducer(addrs, cfg)
	if err != nil {
		return nil, err
	}
	return &TestProducer{prod: prod}, nil
}

func (tp *TestProducer) StartSending(ctx context.Context, data chan string, key string, topic string) error {
	for {
		select {
		case d := <-data:
			msg := &sarama.ProducerMessage{Topic: topic, Key: sarama.StringEncoder(key), Value: sarama.StringEncoder(d)}
			tp.prod.Input() <- msg
		case <-ctx.Done():
			return nil
		case err := <-tp.prod.Errors():
			return err
		}
	}
}

func (tp *TestProducer) StopSending() error {
	return tp.prod.Close()
}
