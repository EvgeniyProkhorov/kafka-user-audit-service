package httptransport

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"
)

// parseListAuditEventsRequest читает query string из HTTP request
// и собирает transport DTO для дальнейшей валидации.
func parseListAuditEventsRequest(r *http.Request) (ListAuditEventsRequest, error) {
	query := r.URL.Query()

	var page *int
	if rawPage := query.Get("page"); rawPage != "" {
		value, err := strconv.Atoi(rawPage)
		if err != nil {
			return ListAuditEventsRequest{}, fmt.Errorf("parse page: %w", err)
		}
		page = &value
	}

	var limit *int
	if rawLimit := query.Get("limit"); rawLimit != "" {
		value, err := strconv.Atoi(rawLimit)
		if err != nil {
			return ListAuditEventsRequest{}, fmt.Errorf("parse limit: %w", err)
		}
		limit = &value
	}

	return ListAuditEventsRequest{
		UserID: query.Get("user_id"),
		Action: query.Get("action"),
		From:   query.Get("from"),
		To:     query.Get("to"),
		Page:   page,
		Limit:  limit,
	}, nil
}

func decodeJSONBody(r *http.Request, dst any) error {
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(dst); err != nil {
		return fmt.Errorf("decode json body: %w", err)
	}

	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		if err == nil {
			return fmt.Errorf("json body must contain only one JSON value")
		}
		return fmt.Errorf("decode extra json body: %w", err)
	}
	return nil
}

// parseOptionalDate парсит optional query date в формате YYYY-MM-DD.
func parseOptionalDate(value string) (*time.Time, error) {
	if value == "" {
		return nil, nil
	}

	// time.DateOnly — формат "2006-01-02".
	// Он подходит под query-параметры from=2024-01-01.
	parsed, err := time.Parse(time.DateOnly, value)
	if err != nil {
		return nil, fmt.Errorf("parse date: %w", err)
	}

	return &parsed, nil
}
