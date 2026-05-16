package service

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"

	"kafka-user-audit-service-practice/internal/domain"
)

type userActionOutboxPayload struct {
	EventID    string          `json:"event_id"`
	UserID     string          `json:"user_id"`
	Action     string          `json:"action"`
	ResourceID string          `json:"resource_id"`
	Meta       json.RawMessage `json:"meta" swaggertype:"object"`
	Timestamp  string          `json:"timestamp"`
}

func buildUserActionOutboxMessage(event domain.AuditEvent, topic string) (domain.OutboxMessage, error) {
	payload := userActionOutboxPayload{
		EventID:    event.EventID,
		UserID:     event.UserID,
		Action:     string(event.Action),
		ResourceID: event.ResourceID,
		Meta:       event.Meta,
		Timestamp:  event.Timestamp.Format(time.RFC3339Nano),
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return domain.OutboxMessage{}, fmt.Errorf("marshal user action outbox payload: %w", err)
	}

	return domain.OutboxMessage{
		ID:         uuid.NewString(),
		Topic:      topic,
		MessageKey: event.UserID,
		Payload:    body,
		Status:     domain.OutboxStatusPending,
		Attempts:   0,
	}, nil
}
