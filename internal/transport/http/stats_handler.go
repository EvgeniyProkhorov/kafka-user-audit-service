package httptransport

import (
	"context"
	"net/http"

	"kafka-user-audit-service-practice/internal/domain"
	"kafka-user-audit-service-practice/internal/response"
	"kafka-user-audit-service-practice/internal/service"
)

type StatsService interface {
	GetUserStats(ctx context.Context, input service.GetUserStatsInput) (service.GetUserStatsOutput, error)
}

// StatsHandler обрабатывает HTTP-запросы, связанные со статистикой.
type StatsHandler struct {
	service   StatsService
	validator Validator
}

// NewStatsHandler создаёт HTTP handler для stats endpoints.
func NewStatsHandler(service StatsService, validator Validator) *StatsHandler {
	return &StatsHandler{
		service:   service,
		validator: validator,
	}
}

// GetUserStats обрабатывает GET /api/stats.
//
// @Summary Получить сводную статистику
// @Description Возвращает агрегированную статистику пользователя из PostgreSQL. Для простоты данные считаются из БД; в production такие агрегаты можно считать через Kafka Streams или ksqlDB.
// @Tags stats
// @Produce json
// @Param user_id query string true "User ID"
// @Param group_by query string true "Group by: action or day" Enums(action, day)
// @Success 200 {object} httptransport.GetStatsResponse
// @Failure 400 {object} response.ErrorResponse
// @Failure 500 {object} response.ErrorResponse
// @Router /api/stats [get]
func (h *StatsHandler) GetUserStats(w http.ResponseWriter, r *http.Request) {
	req := GetStatsRequest{
		UserID:  r.URL.Query().Get("user_id"),
		GroupBy: r.URL.Query().Get("group_by"),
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

	input := service.GetUserStatsInput{
		UserID:  req.UserID,
		GroupBy: domain.StatsGroupBy(req.GroupBy),
	}

	output, err := h.service.GetUserStats(r.Context(), input)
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

	items := make([]StatsItemResponse, 0, len(output.Items))
	for _, item := range output.Items {
		items = append(items, StatsItemResponse{
			Group: item.Group,
			Count: item.Count,
		})
	}

	response.WriteJSON(w, http.StatusOK, GetStatsResponse{
		GroupBy: string(output.GroupBy),
		Items:   items,
	})
}
