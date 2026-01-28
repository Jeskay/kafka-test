package consumer

import "github.com/IBM/sarama"

type TestGroup struct {
	handle func(key, value string)
}

func NewTestGroup(handleFunc func(key, value string)) *TestGroup {
	return &TestGroup{handleFunc}
}

func (tg *TestGroup) Setup(_ sarama.ConsumerGroupSession) error { return nil }

func (tg *TestGroup) Cleanup(_ sarama.ConsumerGroupSession) error { return nil }

func (tg *TestGroup) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		tg.handle(string(msg.Key), string(msg.Value))
		session.MarkMessage(msg, "")
		session.Commit()
	}
	return nil
}
