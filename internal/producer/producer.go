package producer

import (
	"context"

	"github.com/IBM/sarama"
)

type TestProducer struct {
	prod  sarama.SyncProducer
}

func NewTestProducer(addrs []string, cfg *sarama.Config) (*TestProducer, error) {
	prod, err := sarama.NewSyncProducer(addrs, cfg)
	if err != nil {
		return nil, err
	}
	return &TestProducer{prod: prod}, nil
}

func (tp *TestProducer) StartSending(ctx context.Context, data chan string, topic string) error {
	for {
		select {
		case d := <-data:
			msg := &sarama.ProducerMessage{Topic: topic, Value: sarama.StringEncoder(d)}
			_, _, err := tp.prod.SendMessage(msg)
			if err != nil {
				return err
			}
		case <-ctx.Done():
			return nil
		}
	}
}

func (tp *TestProducer) StopSending() error {
	return tp.prod.Close()
}
