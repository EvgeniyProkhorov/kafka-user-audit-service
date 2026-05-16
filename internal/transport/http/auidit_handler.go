package httptransport

import (
	"context"
	"kafka-user-audit-service-practice/internal/response"
	"kafka-user-audit-service-practice/internal/service"
	"log"
	"net/http"
	"time"
)

type Validator interface {
	Validate(v any) error
}

type AuditService interface {
	CreateAuditEvent(ctx context.Context, input service.CreateAuditEventInput) (service.CreateAuditEventOutput, error)
	ListAuditEvents(ctx context.Context, input service.ListAuditEventsInput) (service.ListAuditEventsOutput, error)
}

type AuditHandler struct {
	service   AuditService
	validator Validator
}

func NewAuditHandler(service AuditService, validator Validator) *AuditHandler {
	return &AuditHandler{
		service:   service,
		validator: validator,
	}
}

// CreateAuditEvent обрабатывает POST /api/audit.
//
// @Summary Записать пользовательское действие
// @Description Сохраняет audit-событие в PostgreSQL и публикует сообщение в Kafka topic user-actions с ключом user_id.
// @Tags audit
// @Accept json
// @Produce json
// @Param request body CreateAuditEventRequest true "Audit event payload"
// @Success 201 {object} CreateAuditEventResponse
// @Failure 400 {object} response.ErrorResponse
// @Failure 500 {object} response.ErrorResponse
// @Router /api/audit [post]
func (h *AuditHandler) CreateAuditEvent(w http.ResponseWriter, r *http.Request) {
	var req CreateAuditEventRequest

	if err := decodeJSONBody(r, &req); err != nil {
		response.WriteError(
			w,
			http.StatusBadRequest,
			"BAD_REQUEST",
			"invalid json body",
			nil,
		)
		return
	}

	if err := h.validator.Validate(req); err != nil {
		fields := response.ValidationFields(err)
		response.WriteError(
			w,
			http.StatusBadRequest,
			"VALIDATION_ERROR",
			"validation failed",
			fields,
		)
		return
	}

	input := service.CreateAuditEventInput{
		UserID:     req.UserID,
		Action:     req.Action,
		ResourceID: req.ResourceID,
		Meta:       req.Meta,
	}

	output, err := h.service.CreateAuditEvent(r.Context(), input)
	if err != nil {
		log.Printf("create audit event: %v", err)

		response.WriteError(
			w,
			http.StatusInternalServerError,
			"INTERNAL_ERROR",
			"internal server error",
			nil,
		)
		return
	}

	res := CreateAuditEventResponse{
		EventID:   output.EventID,
		Timestamp: output.Timestamp.Format(time.RFC3339),
	}

	response.WriteJSON(w, http.StatusCreated, res)
}

// ListAuditEvents обрабатывает GET /api/audit.
//
// @Summary Получить историю действий пользователя
// @Description Возвращает audit-события пользователя из PostgreSQL с фильтрацией и пагинацией.
// @Tags audit
// @Produce json
// @Param user_id query string true "User ID"
// @Param action query string false "Action filter: login, view, purchase" Enums(login, view, purchase)
// @Param from query string false "Start date filter in YYYY-MM-DD format"
// @Param to query string false "End date filter in YYYY-MM-DD format"
// @Param page query int false "Page number, default 1" minimum(1)
// @Param limit query int false "Page size, default 50, max 100" minimum(1) maximum(100)
// @Success 200 {object} ListAuditEventsResponse
// @Failure 400 {object} response.ErrorResponse
// @Failure 500 {object} response.ErrorResponse
// @Router /api/audit [get]
func (h *AuditHandler) ListAuditEvents(w http.ResponseWriter, r *http.Request) {
	req, err := parseListAuditEventsRequest(r)
	if err != nil {
		response.WriteError(
			w,
			http.StatusBadRequest,
			"BAD_REQUEST",
			"invalid query params",
			nil,
		)
		return
	}

	if err := h.validator.Validate(req); err != nil {
		response.WriteError(
			w,
			http.StatusBadRequest,
			"VALIDATION_ERROR",
			"validation failed",
			response.ValidationFields(err),
		)
		return
	}

	from, err := parseOptionalDate(req.From)
	if err != nil {
		response.WriteError(
			w,
			http.StatusBadRequest,
			"BAD_REQUEST",
			"invalid from date",
			nil,
		)
		return
	}

	to, err := parseOptionalDate(req.To)
	if err != nil {
		response.WriteError(
			w,
			http.StatusBadRequest,
			"BAD_REQUEST",
			"invalid to date",
			nil,
		)
		return
	}

	page := 1
	if req.Page != nil {
		page = *req.Page
	}

	limit := 50
	if req.Limit != nil {
		limit = *req.Limit
	}

	input := service.ListAuditEventsInput{
		UserID: req.UserID,
		Action: req.Action,
		From:   from,
		To:     to,
		Page:   page,
		Limit:  limit,
	}

	output, err := h.service.ListAuditEvents(r.Context(), input)
	if err != nil {
		response.WriteError(
			w,
			http.StatusInternalServerError,
			"INTERNAL_ERROR",
			"internal server error",
			nil,
		)
		return
	}

	items := make([]AuditEventResponse, 0, len(output.Items))
	for _, item := range output.Items {
		items = append(items, AuditEventResponse{
			EventID:    item.EventID,
			Action:     item.Action,
			ResourceID: item.ResourceID,
			Meta:       item.Meta,
			Timestamp:  item.Timestamp.Format(time.RFC3339Nano),
		})
	}

	response.WriteJSON(w, http.StatusOK, ListAuditEventsResponse{
		Items: items,
	})
}
