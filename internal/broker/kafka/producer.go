package kafka

import (
	"context"
	"fmt"

	kafkago "github.com/segmentio/kafka-go"

	"kafka-user-audit-service-practice/internal/domain"
)

// Producer отвечает за публикацию audit-событий в Kafka.
type Producer struct {
	writer *kafkago.Writer
	topic  string
}

// NewProducer собирает Kafka producer с нужными broker-адресами и topic.ы
func NewProducer(brokers []string, topic string) *Producer {
	return &Producer{
		topic: topic,
		writer: &kafkago.Writer{
			Addr:         kafkago.TCP(brokers...),
			Topic:        topic,
			Balancer:     &kafkago.Hash{},
			RequiredAcks: kafkago.RequireAll,
		},
	}
}

func (p *Producer) Close() error {
	if err := p.writer.Close(); err != nil {
		return fmt.Errorf("close kafka writer: %w", err)
	}

	return nil
}

// PublishOutboxMessage публикует уже готовое outbox-сообщение в Kafka.
func (p *Producer) PublishOutboxMessage(ctx context.Context, message domain.OutboxMessage) error {
	if message.Topic != p.topic {
		return fmt.Errorf("unexpected outbox topic: got %s, want %s", message.Topic, p.topic)
	}

	if err := p.writer.WriteMessages(ctx, kafkago.Message{
		Key:   []byte(message.MessageKey),
		Value: message.Payload,
	}); err != nil {
		return fmt.Errorf("write outbox message: %w", err)
	}

	return nil
}
