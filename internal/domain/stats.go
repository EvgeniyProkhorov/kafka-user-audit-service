package domain

import "time"

type StatsGroupBy string

const (
	StatsGroupByAction StatsGroupBy = "action"
	StatsGroupByDay    StatsGroupBy = "day"
)

type StatsItem struct {
	Group string
	Count int
}

// StatsCacheItem описывает агрегированную статистику за временное окно.
type StatsCacheItem struct {
	WindowStart time.Time
	WindowEnd   time.Time
	Action      AuditAction
	Count       int64
}
