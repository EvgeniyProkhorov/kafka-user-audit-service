package httptransport

import (
	"context"
	"net/http"
	"time"

	"kafka-user-audit-service-practice/internal/response"
	"kafka-user-audit-service-practice/internal/service"
)

// RebuildStatsService описывает use case,
type RebuildStatsService interface {
	RebuildStats(ctx context.Context, input service.RebuildStatsInput) error
}

// AdminHandler обрабатывает admin HTTP endpoints.
type AdminHandler struct {
	rebuildStatsService RebuildStatsService
	validator           Validator
}

// NewAdminHandler создаёт handler для admin endpoints.
func NewAdminHandler(
	rebuildStatsService RebuildStatsService,
	validator Validator,
) *AdminHandler {
	return &AdminHandler{
		rebuildStatsService: rebuildStatsService,
		validator:           validator,
	}
}

// RebuildStats обрабатывает POST /api/admin/rebuild-stats.
//
// @Summary Пересчитать статистику через Kafka replay
// @Description Перечитывает события из Kafka topic user-actions за указанный период и пересчитывает агрегаты в stats_cache. Это демонстрация replay-возможностей Kafka.
// @Tags admin
// @Produce json
// @Param from query string true "Start date in YYYY-MM-DD format"
// @Param to query string true "End date in YYYY-MM-DD format"
// @Success 200 {object} httptransport.RebuildStatsResponse
// @Failure 400 {object} response.ErrorResponse
// @Failure 500 {object} response.ErrorResponse
// @Router /api/admin/rebuild-stats [post]
func (h *AdminHandler) RebuildStats(w http.ResponseWriter, r *http.Request) {
	req := RebuildStatsRequest{
		From: r.URL.Query().Get("from"),
		To:   r.URL.Query().Get("to"),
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

	input := service.RebuildStatsInput{
		From: *from,
		To:   *to,
	}

	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()

	if err := h.rebuildStatsService.RebuildStats(ctx, input); err != nil {
		response.WriteError(
			w,
			http.StatusInternalServerError,
			"INTERNAL_ERROR",
			"internal server error",
			nil,
		)
		return
	}

	response.WriteJSON(w, http.StatusOK, RebuildStatsResponse{
		Status: "rebuilt",
	})
}
