package handler

import (
	"context"
	"net/http"
	"time"
)

// Pinger — зависимость для проверки доступности БД на GET /health.
// *pgxpool.Pool удовлетворяет интерфейс (метод Ping(ctx)).
type Pinger interface {
	Ping(ctx context.Context) error
}

// healthPingTimeout — таймаут проверки БД (спецификация §14.1: ~1 сек).
const healthPingTimeout = time.Second

// healthResponse — тело ответа GET /health.
type healthResponse struct {
	Status string `json:"status"`
}

// health — GET /health без авторизации (спецификация §4, §14.1):
// доступность БД проверяется ping'ом с таймаутом 1 сек; доступна —
// 200 {"status": "ok"}, недоступна (или таймаут) — 503
// {"status": "unhealthy"} без деталей ошибки в теле.
func (a *api) health(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), healthPingTimeout)
	defer cancel()
	if err := a.pinger.Ping(ctx); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, healthResponse{Status: "unhealthy"})
		return
	}
	writeJSON(w, http.StatusOK, healthResponse{Status: "ok"})
}
