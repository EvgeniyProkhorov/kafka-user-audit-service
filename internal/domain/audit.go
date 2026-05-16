package domain

import (
	"encoding/json"
	"time"
)

type AuditAction string

const (
	AuditActionLogin    AuditAction = "login"
	AuditActionView     AuditAction = "view"
	AuditActionPurchase AuditAction = "purchase"
)

type AuditEvent struct {
	EventID    string
	UserID     string
	Action     AuditAction
	ResourceID string
	Meta       json.RawMessage
	Timestamp  time.Time
}

type AuditListFilter struct {
	UserID string
	Action string
	From   *time.Time
	To     *time.Time
	Limit  int
	Offset int
}
