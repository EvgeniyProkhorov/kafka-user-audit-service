package postgres

import (
	"context"
	"database/sql"
	"fmt"

	"kafka-user-audit-service-practice/internal/domain"
)

type OutboxRepository struct {
	db *sql.DB
}

// NewOutboxRepository создаёт PostgreSQL-реализацию OutboxRepository.
func NewOutboxRepository(db *sql.DB) *OutboxRepository {
	return &OutboxRepository{
		db: db,
	}
}

// ClaimPending атомарно забирает пачку pending outbox-сообщений и переводит их в status=processing.
func (r *OutboxRepository) ClaimPending(ctx context.Context, limit int) ([]domain.OutboxMessage, error) {
	const query = `
		WITH claimed AS (
			SELECT id
			FROM outbox_messages
			WHERE status = 'pending'
			ORDER BY created_at
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE outbox_messages AS om
		SET
			status = 'processing',
			updated_at = NOW()
		FROM claimed
		WHERE om.id = claimed.id
		RETURNING
			om.id,
			om.topic,
			om.message_key,
			om.payload,
			om.status,
			om.attempts,
			om.last_error,
			om.created_at,
			om.updated_at,
			om.published_at
	`

	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin claim pending outbox transaction: %w", err)
	}

	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	rows, err := tx.QueryContext(ctx, query, limit)
	if err != nil {
		return nil, fmt.Errorf("claim pending outbox messages: %w", err)
	}
	defer rows.Close()

	messages := make([]domain.OutboxMessage, 0, limit)

	for rows.Next() {
		var message domain.OutboxMessage

		if err := rows.Scan(
			&message.ID,
			&message.Topic,
			&message.MessageKey,
			&message.Payload,
			&message.Status,
			&message.Attempts,
			&message.LastError,
			&message.CreatedAt,
			&message.UpdatedAt,
			&message.PublishedAt,
		); err != nil {
			return nil, fmt.Errorf("scan claimed outbox message: %w", err)
		}

		messages = append(messages, message)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate claimed outbox messages: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit claim pending outbox transaction: %w", err)
	}

	committed = true
	return messages, nil
}

// MarkPublished помечает outbox-сообщение как успешно опубликованное.
func (r *OutboxRepository) MarkPublished(ctx context.Context, id string) error {
	const query = `
		UPDATE outbox_messages
		SET
			status = 'published',
			published_at = NOW(),
			updated_at = NOW(),
			last_error = NULL
		WHERE id = $1
		  AND status = 'processing'
	`

	result, err := r.db.ExecContext(ctx, query, id)
	if err != nil {
		return fmt.Errorf("mark outbox message published: %w", err)
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("get mark published affected rows: %w", err)
	}

	if affected == 0 {
		return fmt.Errorf("outbox message not marked published: id=%s", id)
	}

	return nil
}

// MarkFailed фиксирует неуспешную попытку публикации.
func (r *OutboxRepository) MarkFailed(ctx context.Context, id string, publishErr error) error {
	const query = `
		UPDATE outbox_messages
		SET
			status = 'pending',
			attempts = attempts + 1,
			last_error = $2,
			updated_at = NOW()
		WHERE id = $1
		  AND status = 'processing'
	`

	result, err := r.db.ExecContext(ctx, query, id, publishErr.Error())
	if err != nil {
		return fmt.Errorf("mark outbox message failed: %w", err)
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("get mark failed affected rows: %w", err)
	}

	if affected == 0 {
		return fmt.Errorf("outbox message not marked failed: id=%s", id)
	}

	return nil
}
