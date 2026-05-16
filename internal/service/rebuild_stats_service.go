package service

import (
	"context"
	"fmt"
	"log"
	"time"

	"kafka-user-audit-service-practice/internal/domain"
)

// AuditEventReplayReader описывает поведение источника, который умеет перечитывать audit-события за период.
type AuditEventReplayReader interface {
	ReadEvents(ctx context.Context, from time.Time, to time.Time) ([]domain.AuditEvent, error)
}

// RebuildStatsRepository описывает поведение хранилища, которое нужно use case-у rebuild stats.
type RebuildStatsRepository interface {
	SaveStatsCache(ctx context.Context, items []domain.StatsCacheItem) error
}

// RebuildStatsService описывает admin use case пересчёта статистики.
type RebuildStatsService interface {
	RebuildStats(ctx context.Context, input RebuildStatsInput) error
}

// RebuildStatsInput описывает входные данные admin use case.
type RebuildStatsInput struct {
	From time.Time
	To   time.Time
}

type rebuildStatsService struct {
	reader AuditEventReplayReader
	repo   RebuildStatsRepository
}

// NewRebuildStatsService собирает use case пересчёта статистики.
func NewRebuildStatsService(
	reader AuditEventReplayReader,
	repo RebuildStatsRepository,
) RebuildStatsService {
	return &rebuildStatsService{
		reader: reader,
		repo:   repo,
	}
}

// RebuildStats перечитывает audit-события за период и пересчитывает статистику.
func (s *rebuildStatsService) RebuildStats(ctx context.Context, input RebuildStatsInput) error {
	events, err := s.reader.ReadEvents(ctx, input.From, input.To)
	if err != nil {
		return fmt.Errorf("read events for stats rebuild: %w", err)
	}

	log.Printf(
		"rebuild stats: from=%s to=%s events=%d",
		input.From.Format(time.RFC3339),
		input.To.Format(time.RFC3339),
		len(events),
	)

	items := aggregateEventsByActionForPeriod(events, input.From, input.To)

	log.Printf(
		"rebuild stats: aggregate_items=%d",
		len(items),
	)

	if err := s.repo.SaveStatsCache(ctx, items); err != nil {
		return fmt.Errorf("save rebuilt stats cache: %w", err)
	}

	return nil
}

// aggregateEventsByActionForPeriod считает количество событий по action за период.
func aggregateEventsByActionForPeriod(
	events []domain.AuditEvent,
	from time.Time,
	to time.Time,
) []domain.StatsCacheItem {
	counts := make(map[domain.AuditAction]int64)

	for _, event := range events {
		if event.Timestamp.Before(from) || !event.Timestamp.Before(to) {
			continue
		}

		counts[event.Action]++
	}

	items := make([]domain.StatsCacheItem, 0, len(counts))
	for action, count := range counts {
		items = append(items, domain.StatsCacheItem{
			WindowStart: from,
			WindowEnd:   to,
			Action:      action,
			Count:       count,
		})
	}

	return items
}
