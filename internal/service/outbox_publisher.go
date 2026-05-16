package service

import (
	"context"
	"fmt"
	"log"

	"kafka-user-audit-service-practice/internal/domain"
)

type OutboxRepository interface {
	// ClaimPending атомарно забирает pending-сообщения и переводит их в processing.
	ClaimPending(ctx context.Context, limit int) ([]domain.OutboxMessage, error)

	// MarkPublished помечает сообщение как успешно опубликованное.
	MarkPublished(ctx context.Context, id string) error

	// MarkFailed фиксирует неуспешную попытку публикации и возвращает сообщение в pending для повторной попытки.
	MarkFailed(ctx context.Context, id string, publishErr error) error
}

type OutboxBrokerPublisher interface {
	PublishOutboxMessage(ctx context.Context, message domain.OutboxMessage) error
}

type OutboxPublisher struct {
	repo      OutboxRepository
	publisher OutboxBrokerPublisher
	batchSize int
}

func NewOutboxPublisher(
	repo OutboxRepository,
	publisher OutboxBrokerPublisher,
	batchSize int,
) *OutboxPublisher {
	return &OutboxPublisher{
		repo:      repo,
		publisher: publisher,
		batchSize: batchSize,
	}
}

// RunOnce выполняет одну итерацию публикации outbox-сообщений.
func (p *OutboxPublisher) RunOnce(ctx context.Context) error {
	messages, err := p.repo.ClaimPending(ctx, p.batchSize)
	if err != nil {
		return fmt.Errorf("claim pending outbox messages: %w", err)
	}

	if len(messages) == 0 {
		return nil
	}

	for _, message := range messages {
		if err := p.publisher.PublishOutboxMessage(ctx, message); err != nil {
			log.Printf(
				"outbox publish failed: id=%s topic=%s key=%s err=%v",
				message.ID,
				message.Topic,
				message.MessageKey,
				err,
			)

			if markErr := p.repo.MarkFailed(ctx, message.ID, err); markErr != nil {
				return fmt.Errorf("mark outbox message failed: %w", markErr)
			}

			continue
		}

		if err := p.repo.MarkPublished(ctx, message.ID); err != nil {
			return fmt.Errorf("mark outbox message published: %w", err)
		}

		log.Printf(
			"outbox message published: id=%s topic=%s key=%s",
			message.ID,
			message.Topic,
			message.MessageKey,
		)
	}

	return nil
}
