package kafka

import "encoding/json"

type userActionMessage struct {
	EventID    string          `json:"event_id"`
	UserID     string          `json:"user_id"`
	Action     string          `json:"action"`
	ResourceID string          `json:"resource_id"`
	Meta       json.RawMessage `json:"meta"`
	Timestamp  string          `json:"timestamp"`
}
