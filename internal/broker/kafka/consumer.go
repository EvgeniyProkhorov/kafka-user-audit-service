package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"kafka-user-audit-service-practice/internal/domain"
	"kafka-user-audit-service-practice/internal/service"
	"log"
	"time"

	kafkago "github.com/segmentio/kafka-go"
)

// AnalyticsHandler описывает поведение,
type AnalyticsHandler interface {
	ProcessUserActionsBatch(ctx context.Context, input service.ProcessUserActionsBatchInput) error
}

// AnalyticsConsumer читает user action messages из Kafka и передаёт их в analytics use case.
type AnalyticsConsumer struct {
	reader    *kafkago.Reader
	handler   AnalyticsHandler
	batchSize int

	// lastRebalances хранит последнее известное значение reader stats.
	//
	// kafka-go Reader не даёт прямые callbacks assigned/revoked,
	// поэтому мы отслеживаем рост счётчика rebalances через Reader.Stats().
	lastRebalances int64
}

// NewAnalyticsConsumer создаёт Kafka consumer для analytics-group.
func NewAnalyticsConsumer(
	brokers []string,
	topic string,
	groupID string,
	batchSize int,
	handler AnalyticsHandler,
) *AnalyticsConsumer {
	return &AnalyticsConsumer{
		reader: kafkago.NewReader(kafkago.ReaderConfig{
			Brokers:  brokers,
			Topic:    topic,
			GroupID:  groupID,
			MinBytes: 1,
			MaxBytes: 10e6,
		}),
		handler:   handler,
		batchSize: batchSize,
	}
}

// RunOnce читает batch сообщений из Kafka, передаёт их в analytics use case и commit-ит offsets только после успешной обработки.
func (c *AnalyticsConsumer) RunOnce(ctx context.Context) error {
	c.logRebalanceIfChanged()

	messages := make([]kafkago.Message, 0, c.batchSize)
	events := make([]domain.AuditEvent, 0, c.batchSize)

	for len(messages) < c.batchSize {
		fetchCtx, cancel := context.WithTimeout(ctx, 2*time.Second)

		msg, err := c.reader.FetchMessage(fetchCtx)

		cancel()

		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				break
			}

			if errors.Is(err, context.Canceled) {
				return nil
			}

			return fmt.Errorf("fetch kafka message: %w", err)
		}

		log.Printf(
			"kafka message fetched: key=%s partition=%d offset=%d",
			string(msg.Key),
			msg.Partition,
			msg.Offset,
		)

		event, err := decodeUserActionMessage(msg)
		if err != nil {
			return fmt.Errorf(
				"decode kafka message partition=%d offset=%d: %w",
				msg.Partition,
				msg.Offset,
				err,
			)
		}

		messages = append(messages, msg)
		events = append(events, event)
	}

	if len(messages) == 0 {
		return nil
	}

	if err := c.handler.ProcessUserActionsBatch(ctx, service.ProcessUserActionsBatchInput{
		Events: events,
		Now:    time.Now().UTC(),
	}); err != nil {
		return fmt.Errorf("process user actions batch: %w", err)
	}

	if err := c.reader.CommitMessages(ctx, messages...); err != nil {
		return fmt.Errorf("commit kafka messages: %w", err)
	}

	log.Printf("kafka messages committed: count=%d", len(messages))

	c.logRebalanceIfChanged()

	return nil
}

// Close закрывает Kafka reader.
func (c *AnalyticsConsumer) Close() error {
	if err := c.reader.Close(); err != nil {
		return fmt.Errorf("close kafka analytics consumer: %w", err)
	}

	return nil
}

// decodeUserActionMessage преобразует Kafka message в domain.AuditEvent.
func decodeUserActionMessage(msg kafkago.Message) (domain.AuditEvent, error) {
	var payload userActionMessage

	if err := json.Unmarshal(msg.Value, &payload); err != nil {
		return domain.AuditEvent{}, fmt.Errorf("unmarshal user action message: %w", err)
	}

	timestamp, err := time.Parse(time.RFC3339Nano, payload.Timestamp)
	if err != nil {
		return domain.AuditEvent{}, fmt.Errorf("parse user action timestamp: %w", err)
	}

	return domain.AuditEvent{
		EventID:    payload.EventID,
		UserID:     payload.UserID,
		Action:     domain.AuditAction(payload.Action),
		ResourceID: payload.ResourceID,
		Meta:       payload.Meta,
		Timestamp:  timestamp,
	}, nil
}

// logRebalanceIfChanged логирует факт rebalance consumer group,
// если kafka-go Reader сообщил рост счётчика Rebalances.
//
// Важно: kafka-go Reader не предоставляет прямые callbacks
// onPartitionsAssigned/onPartitionsRevoked.
// Поэтому здесь мы логируем сам факт rebalance.
// Конкретные partition/offset каждого сообщения логируются при FetchMessage.
func (c *AnalyticsConsumer) logRebalanceIfChanged() {
	stats := c.reader.Stats()

	if stats.Rebalances == c.lastRebalances {
		return
	}

	log.Printf(
		"kafka consumer group rebalance detected: previous_rebalances=%d current_rebalances=%d",
		c.lastRebalances,
		stats.Rebalances,
	)

	c.lastRebalances = stats.Rebalances
}
