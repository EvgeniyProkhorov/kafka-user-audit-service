package httptransport

import "encoding/json"

type CreateAuditEventRequest struct {
	UserID     string          `json:"user_id" validate:"required"`
	Action     string          `json:"action" validate:"required,oneof=login view purchase"`
	ResourceID string          `json:"resource_id" validate:"required"`
	Meta       json.RawMessage `json:"meta" swaggertype:"object"`
}

type CreateAuditEventResponse struct {
	EventID   string `json:"event_id"`
	Timestamp string `json:"timestamp"`
}

type ListAuditEventsRequest struct {
	UserID string `query:"user_id" validate:"required"`
	Action string `query:"action" validate:"omitempty,oneof=login view purchase"`
	From   string `query:"from" validate:"omitempty"`
	To     string `query:"to" validate:"omitempty"`
	Page   *int   `query:"page" validate:"omitempty,min=1"`
	Limit  *int   `query:"limit" validate:"omitempty,min=1,max=100"`
}

type AuditEventResponse struct {
	EventID    string          `json:"event_id"`
	Action     string          `json:"action"`
	ResourceID string          `json:"resource_id"`
	Meta       json.RawMessage `json:"meta" swaggertype:"object"`
	Timestamp  string          `json:"timestamp"`
}

type ListAuditEventsResponse struct {
	Items []AuditEventResponse `json:"items"`
}

type GetStatsRequest struct {
	UserID  string `query:"user_id" validate:"required"`
	GroupBy string `query:"group_by" validate:"required,oneof=action day"`
}

type StatsItemResponse struct {
	Group string `json:"group"`
	Count int    `json:"count"`
}

type GetStatsResponse struct {
	GroupBy string              `json:"group_by"`
	Items   []StatsItemResponse `json:"items"`
}

type RebuildStatsRequest struct {
	From string `query:"from" validate:"required"`
	To   string `query:"to" validate:"required"`
}

type RebuildStatsResponse struct {
	Status string `json:"status"`
}
