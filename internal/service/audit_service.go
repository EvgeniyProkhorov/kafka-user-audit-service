package service

import (
	"context"
	"encoding/json"
	"fmt"
	"kafka-user-audit-service-practice/internal/domain"
	"time"

	"github.com/google/uuid"
)

type CreateAuditEventInput struct {
	UserID     string
	Action     string
	ResourceID string
	Meta       json.RawMessage
}

type CreateAuditEventOutput struct {
	EventID   string
	Timestamp time.Time
}

type ListAuditEventsInput struct {
	UserID string
	Action string
	From   *time.Time
	To     *time.Time
	Page   int
	Limit  int
}

type AuditEventListItemOutput struct {
	EventID    string
	Action     string
	ResourceID string
	Meta       json.RawMessage
	Timestamp  time.Time
}

type ListAuditEventsOutput struct {
	Items []AuditEventListItemOutput
}

type AuditRepository interface {
	Create(ctx context.Context, event domain.AuditEvent) error
	CreateWithOutbox(ctx context.Context, event domain.AuditEvent, outbox domain.OutboxMessage) error
	List(ctx context.Context, filter domain.AuditListFilter) ([]domain.AuditEvent, error)
}

type AuditService interface {
	CreateAuditEvent(ctx context.Context, input CreateAuditEventInput) (CreateAuditEventOutput, error)
	ListAuditEvents(ctx context.Context, input ListAuditEventsInput) (ListAuditEventsOutput, error)
}

type auditService struct {
	repo             AuditRepository
	userActionsTopic string
}

func NewAuditService(repo AuditRepository, userActionsTopic string) AuditService {
	return &auditService{
		repo:             repo,
		userActionsTopic: userActionsTopic,
	}
}

// CreateAuditEvent создаёт audit event и pending outbox message.
func (s *auditService) CreateAuditEvent(ctx context.Context, input CreateAuditEventInput) (CreateAuditEventOutput, error) {
	now := time.Now().UTC()

	meta := input.Meta
	if len(meta) == 0 {
		meta = json.RawMessage(`{}`)
	}

	event := domain.AuditEvent{
		EventID:    uuid.NewString(),
		UserID:     input.UserID,
		Action:     domain.AuditAction(input.Action),
		ResourceID: input.ResourceID,
		Meta:       meta,
		Timestamp:  now,
	}

	outboxMessage, err := buildUserActionOutboxMessage(event, s.userActionsTopic)
	if err != nil {
		return CreateAuditEventOutput{}, fmt.Errorf("build user action outbox message: %w", err)
	}

	if err := s.repo.CreateWithOutbox(ctx, event, outboxMessage); err != nil {
		return CreateAuditEventOutput{}, fmt.Errorf("create audit event with outbox: %w", err)
	}

	return CreateAuditEventOutput{
		EventID:   event.EventID,
		Timestamp: event.Timestamp,
	}, nil
}

func (s *auditService) ListAuditEvents(ctx context.Context, input ListAuditEventsInput) (ListAuditEventsOutput, error) {
	offset := (input.Page - 1) * input.Limit

	events, err := s.repo.List(ctx, domain.AuditListFilter{
		UserID: input.UserID,
		Action: input.Action,
		From:   input.From,
		To:     input.To,
		Limit:  input.Limit,
		Offset: offset,
	})
	if err != nil {
		return ListAuditEventsOutput{}, fmt.Errorf("list audit events: %w", err)
	}

	items := make([]AuditEventListItemOutput, 0, len(events))
	for _, event := range events {
		items = append(items, AuditEventListItemOutput{
			EventID:    event.EventID,
			Action:     string(event.Action),
			ResourceID: event.ResourceID,
			Meta:       event.Meta,
			Timestamp:  event.Timestamp,
		})
	}

	return ListAuditEventsOutput{
		Items: items,
	}, nil
}
