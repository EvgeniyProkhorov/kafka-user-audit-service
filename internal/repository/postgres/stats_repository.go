package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"kafka-user-audit-service-practice/internal/domain"
)

// StatsRepository работает с PostgreSQL-данными,
type StatsRepository struct {
	db *sql.DB
}

// NewStatsRepository создаёт PostgreSQL-реализацию StatsRepository.
func NewStatsRepository(db *sql.DB) *StatsRepository {
	return &StatsRepository{
		db: db,
	}
}

// GetUserStats возвращает агрегированную статистику пользователя.
func (r *StatsRepository) GetUserStats(
	ctx context.Context,
	userID string,
	groupBy domain.StatsGroupBy,
) ([]domain.StatsItem, error) {
	switch groupBy {
	case domain.StatsGroupByAction:
		return r.getUserStatsByAction(ctx, userID)

	case domain.StatsGroupByDay:
		return r.getUserStatsByDay(ctx, userID)

	default:
		return nil, fmt.Errorf("unsupported stats group_by: %s", groupBy)
	}
}

// SaveStatsCache сохраняет агрегированную статистику в stats_cache.
func (r *StatsRepository) SaveStatsCache(ctx context.Context, items []domain.StatsCacheItem) error {
	if len(items) == 0 {
		return nil
	}

	const query = `
		INSERT INTO stats_cache (
			window_start,
			window_end,
			action,
			count
		)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (window_start, window_end, action)
		DO UPDATE SET
			count = EXCLUDED.count,
			updated_at = NOW()
	`

	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin save stats cache transaction: %w", err)
	}

	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	for _, item := range items {
		if _, err := tx.ExecContext(
			ctx,
			query,
			item.WindowStart,
			item.WindowEnd,
			string(item.Action),
			item.Count,
		); err != nil {
			return fmt.Errorf("upsert stats cache item: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit save stats cache transaction: %w", err)
	}

	committed = true
	return nil
}

// getUserStatsByAction считает количество audit-событий пользователя по action.
func (r *StatsRepository) getUserStatsByAction(ctx context.Context, userID string) ([]domain.StatsItem, error) {
	const query = `
		SELECT
			action,
			COUNT(*)
		FROM audit_log
		WHERE user_id = $1
		GROUP BY action
		ORDER BY action
	`

	rows, err := r.db.QueryContext(ctx, query, userID)
	if err != nil {
		return nil, fmt.Errorf("query user stats by action: %w", err)
	}
	defer rows.Close()

	items := make([]domain.StatsItem, 0)

	for rows.Next() {
		var item domain.StatsItem

		if err := rows.Scan(
			&item.Group,
			&item.Count,
		); err != nil {
			return nil, fmt.Errorf("scan user stats by action: %w", err)
		}

		items = append(items, item)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate user stats by action: %w", err)
	}

	return items, nil
}

// getUserStatsByDay считает количество audit-событий пользователя по дням.
func (r *StatsRepository) getUserStatsByDay(ctx context.Context, userID string) ([]domain.StatsItem, error) {
	const query = `
		SELECT
			occurred_at::date AS day,
			COUNT(*)
		FROM audit_log
		WHERE user_id = $1
		GROUP BY occurred_at::date
		ORDER BY occurred_at::date
	`

	rows, err := r.db.QueryContext(ctx, query, userID)
	if err != nil {
		return nil, fmt.Errorf("query user stats by day: %w", err)
	}
	defer rows.Close()

	items := make([]domain.StatsItem, 0)

	for rows.Next() {
		var day time.Time
		var count int

		if err := rows.Scan(
			&day,
			&count,
		); err != nil {
			return nil, fmt.Errorf("scan user stats by day: %w", err)
		}

		items = append(items, domain.StatsItem{
			Group: day.Format(time.DateOnly),
			Count: count,
		})
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate user stats by day: %w", err)
	}

	return items, nil
}
