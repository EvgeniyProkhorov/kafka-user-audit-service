package postgres

import (
	"context"
	"database/sql"
	"fmt"

	"kafka-user-audit-service-practice/internal/domain"
)

type AuditRepository struct {
	db *sql.DB
}

type sqlExecutor interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func NewAuditRepository(db *sql.DB) *AuditRepository {
	return &AuditRepository{db: db}
}

// CreateWithOutbox сохраняет audit event и outbox message в одной transaction.
func (r *AuditRepository) CreateWithOutbox(
	ctx context.Context,
	event domain.AuditEvent,
	outbox domain.OutboxMessage,
) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin create audit event with outbox transaction: %w", err)
	}

	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	if err := insertAuditEvent(ctx, tx, event); err != nil {
		return fmt.Errorf("insert audit event in transaction: %w", err)
	}

	if err := insertOutboxMessage(ctx, tx, outbox); err != nil {
		return fmt.Errorf("insert outbox message in transaction: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit create audit event with outbox transaction: %w", err)
	}

	committed = true
	return nil
}

func (r *AuditRepository) Create(ctx context.Context, event domain.AuditEvent) error {
	const query = `
		INSERT INTO audit_log (
			event_id,
			user_id,
			action,
			resource_id,
			meta,
			occurred_at
		)
		VALUES ($1, $2, $3, $4, $5, $6)
	`

	if _, err := r.db.ExecContext(
		ctx,
		query,
		event.EventID,
		event.UserID,
		string(event.Action),
		event.ResourceID,
		event.Meta,
		event.Timestamp,
	); err != nil {
		return fmt.Errorf("insert audit event: %w", err)
	}

	return nil
}

// List возвращает audit-события из PostgreSQL по фильтрам.
func (r *AuditRepository) List(ctx context.Context, filter domain.AuditListFilter) ([]domain.AuditEvent, error) {
	const query = `
		SELECT
			event_id,
			user_id,
			action,
			resource_id,
			meta,
			occurred_at
		FROM audit_log
		WHERE user_id = $1
		  AND ($2 = '' OR action = $2)
		  AND ($3::timestamptz IS NULL OR occurred_at >= $3)
		  AND ($4::timestamptz IS NULL OR occurred_at <= $4)
		ORDER BY occurred_at DESC
		LIMIT $5 OFFSET $6
	`

	rows, err := r.db.QueryContext(
		ctx,
		query,
		filter.UserID,
		filter.Action,
		filter.From,
		filter.To,
		filter.Limit,
		filter.Offset,
	)
	if err != nil {
		return nil, fmt.Errorf("query audit events: %w", err)
	}
	defer rows.Close()

	events := make([]domain.AuditEvent, 0)

	for rows.Next() {
		var event domain.AuditEvent
		var action string

		if err := rows.Scan(
			&event.EventID,
			&event.UserID,
			&action,
			&event.ResourceID,
			&event.Meta,
			&event.Timestamp,
		); err != nil {
			return nil, fmt.Errorf("scan audit event: %w", err)
		}

		event.Action = domain.AuditAction(action)
		events = append(events, event)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate audit events: %w", err)
	}

	return events, nil
}

// insertAuditEvent выполняет INSERT в audit_log.
func insertAuditEvent(ctx context.Context, exec sqlExecutor, event domain.AuditEvent) error {
	const query = `
		INSERT INTO audit_log (
			event_id,
			user_id,
			action,
			resource_id,
			meta,
			occurred_at
		)
		VALUES ($1, $2, $3, $4, $5, $6)
	`

	if _, err := exec.ExecContext(
		ctx,
		query,
		event.EventID,
		event.UserID,
		string(event.Action),
		event.ResourceID,
		event.Meta,
		event.Timestamp,
	); err != nil {
		return fmt.Errorf("exec insert audit event: %w", err)
	}

	return nil
}

// insertOutboxMessage выполняет INSERT в outbox_messages.
func insertOutboxMessage(ctx context.Context, exec sqlExecutor, outbox domain.OutboxMessage) error {
	const query = `
		INSERT INTO outbox_messages (
			id,
			topic,
			message_key,
			payload,
			status,
			attempts
		)
		VALUES ($1, $2, $3, $4, $5, $6)
	`

	if _, err := exec.ExecContext(
		ctx,
		query,
		outbox.ID,
		outbox.Topic,
		outbox.MessageKey,
		outbox.Payload,
		string(outbox.Status),
		outbox.Attempts,
	); err != nil {
		return fmt.Errorf("exec insert outbox message: %w", err)
	}

	return nil
}
