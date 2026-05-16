package domain

import (
	"encoding/json"
	"time"
)

type OutboxStatus string

const (
	OutboxStatusPending    OutboxStatus = "pending"
	OutboxStatusProcessing OutboxStatus = "processing"
	OutboxStatusPublished  OutboxStatus = "published"
	OutboxStatusFailed     OutboxStatus = "failed"
)

type OutboxMessage struct {
	ID string

	Topic      string
	MessageKey string
	Payload    json.RawMessage

	Status   OutboxStatus
	Attempts int

	LastError *string

	CreatedAt   time.Time
	UpdatedAt   time.Time
	PublishedAt *time.Time
}
