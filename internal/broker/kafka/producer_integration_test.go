//go:build integration

package kafka

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	"github.com/testcontainers/testcontainers-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"

	"kafka-user-audit-service-practice/internal/domain"
)

// TestProducerPublishesOutboxMessageToKafka проверяет актуальный integration-flow:
//
// Producer.PublishOutboxMessage
// → Kafka topic user-actions
// → test consumer читает сообщение из Kafka.
func TestProducerPublishesOutboxMessageToKafka(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	kafkaContainer, err := tckafka.Run(
		ctx,
		"confluentinc/confluent-local:7.5.0",
		tckafka.WithClusterID("test-cluster"),
	)
	if err != nil {
		t.Fatalf("start kafka container: %v", err)
	}

	t.Cleanup(func() {
		if err := testcontainers.TerminateContainer(kafkaContainer); err != nil {
			t.Logf("terminate kafka container: %v", err)
		}
	})

	brokers, err := kafkaContainer.Brokers(ctx)
	if err != nil {
		t.Fatalf("get kafka brokers: %v", err)
	}

	const topic = "user-actions"

	conn, err := kafkago.DialContext(ctx, "tcp", brokers[0])
	if err != nil {
		t.Fatalf("dial kafka broker: %v", err)
	}
	defer conn.Close()

	if err := conn.CreateTopics(kafkago.TopicConfig{
		Topic:             topic,
		NumPartitions:     3,
		ReplicationFactor: 1,
	}); err != nil {
		t.Fatalf("create topic: %v", err)
	}

	producer := NewProducer(brokers, topic)
	t.Cleanup(func() {
		if err := producer.Close(); err != nil {
			t.Logf("close producer: %v", err)
		}
	})

	payload := json.RawMessage(`{
		"event_id":"test-event-id",
		"user_id":"test-user-1",
		"action":"login",
		"resource_id":"test-resource-1",
		"meta":{"source":"integration-test"},
		"timestamp":"2026-05-15T10:00:00Z"
	}`)

	outboxMessage := domain.OutboxMessage{
		ID:         "test-outbox-id",
		Topic:      topic,
		MessageKey: "test-user-1",
		Payload:    payload,
		Status:     domain.OutboxStatusProcessing,
		Attempts:   0,
		CreatedAt:  time.Now().UTC(),
		UpdatedAt:  time.Now().UTC(),
	}

	if err := producer.PublishOutboxMessage(ctx, outboxMessage); err != nil {
		t.Fatalf("publish outbox message: %v", err)
	}

	reader := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:     brokers,
		Topic:       topic,
		StartOffset: kafkago.FirstOffset,
		MinBytes:    1,
		MaxBytes:    10e6,
	})
	t.Cleanup(func() {
		if err := reader.Close(); err != nil {
			t.Logf("close reader: %v", err)
		}
	})

	readCtx, readCancel := context.WithTimeout(ctx, 10*time.Second)
	defer readCancel()

	msg, err := reader.FetchMessage(readCtx)
	if err != nil {
		t.Fatalf("fetch message: %v", err)
	}

	if got, want := string(msg.Key), outboxMessage.MessageKey; got != want {
		t.Fatalf("message key mismatch: got %q, want %q", got, want)
	}

	var gotPayload userActionMessage
	if err := json.Unmarshal(msg.Value, &gotPayload); err != nil {
		t.Fatalf("unmarshal message value: %v", err)
	}

	if gotPayload.EventID != "test-event-id" {
		t.Fatalf("event_id mismatch: got %q", gotPayload.EventID)
	}

	if gotPayload.UserID != outboxMessage.MessageKey {
		t.Fatalf("user_id mismatch: got %q, want %q", gotPayload.UserID, outboxMessage.MessageKey)
	}

	if gotPayload.Action != string(domain.AuditActionLogin) {
		t.Fatalf("action mismatch: got %q, want %q", gotPayload.Action, domain.AuditActionLogin)
	}

	if gotPayload.ResourceID != "test-resource-1" {
		t.Fatalf("resource_id mismatch: got %q", gotPayload.ResourceID)
	}

	expectedMeta := `{"source":"integration-test"}`
	if string(gotPayload.Meta) != expectedMeta {
		t.Fatalf("meta mismatch: got %s, want %s", gotPayload.Meta, expectedMeta)
	}
}
