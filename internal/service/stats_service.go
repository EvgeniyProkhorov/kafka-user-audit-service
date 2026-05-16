package service

import (
	"context"
	"fmt"
	"log"
	"time"

	"kafka-user-audit-service-practice/internal/domain"
)

type StatsRepository interface {
	GetUserStats(ctx context.Context, userID string, groupBy domain.StatsGroupBy) ([]domain.StatsItem, error)
	SaveStatsCache(ctx context.Context, items []domain.StatsCacheItem) error
}

type StatsService interface {
	GetUserStats(ctx context.Context, input GetUserStatsInput) (GetUserStatsOutput, error)
	ProcessUserActionsBatch(ctx context.Context, input ProcessUserActionsBatchInput) error
}

type GetUserStatsInput struct {
	UserID  string
	GroupBy domain.StatsGroupBy
}

type GetUserStatsOutput struct {
	GroupBy domain.StatsGroupBy
	Items   []domain.StatsItem
}

type ProcessUserActionsBatchInput struct {
	Events []domain.AuditEvent
	Now    time.Time
}

type statsService struct {
	repo StatsRepository
}

func NewStatsService(repo StatsRepository) StatsService {
	return &statsService{
		repo: repo,
	}
}

func (s *statsService) GetUserStats(ctx context.Context, input GetUserStatsInput) (GetUserStatsOutput, error) {
	items, err := s.repo.GetUserStats(ctx, input.UserID, input.GroupBy)
	if err != nil {
		return GetUserStatsOutput{}, fmt.Errorf("get user stats: %w", err)
	}

	return GetUserStatsOutput{
		GroupBy: input.GroupBy,
		Items:   items,
	}, nil
}

// ProcessUserActionsBatch считает количество действий по типам за последний час
func (s *statsService) ProcessUserActionsBatch(ctx context.Context, input ProcessUserActionsBatchInput) error {
	if len(input.Events) == 0 {
		return nil
	}

	windowEnd := input.Now.UTC()
	windowStart := windowEnd.Add(-1 * time.Hour)

	counts := make(map[domain.AuditAction]int64)

	for _, event := range input.Events {
		if event.Timestamp.Before(windowStart) || !event.Timestamp.Before(windowEnd) {
			continue
		}

		counts[event.Action]++
	}

	log.Printf(
		"analytics aggregation: window_start=%s window_end=%s events=%d action_groups=%d",
		windowStart.Format(time.RFC3339Nano),
		windowEnd.Format(time.RFC3339Nano),
		len(input.Events),
		len(counts),
	)

	if len(counts) == 0 {
		return nil
	}

	items := make([]domain.StatsCacheItem, 0, len(counts))
	for action, count := range counts {
		items = append(items, domain.StatsCacheItem{
			WindowStart: windowStart,
			WindowEnd:   windowEnd,
			Action:      action,
			Count:       count,
		})
	}

	if err := s.repo.SaveStatsCache(ctx, items); err != nil {
		return fmt.Errorf("save stats cache: %w", err)
	}

	return nil
}
