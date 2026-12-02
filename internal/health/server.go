// Package health — HTTP-сервер здоровья consumer/relay (спецификация
// §14.1): /healthz (liveness), /readyz (readiness: ping БД +
// AMQP-флаг), /debug/pprof/* (если включено).
package health

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"time"
)

// dbPingTimeout — максимальное время ожидания ответа БД в /readyz
// (по аналогии с /health API, спецификация §14.1).
const dbPingTimeout = time.Second

// Таймауты HTTP-сервера — как у api и webhook-receiver: Read/Write —
// границы жизни одного запроса (защита от «зависших» клиентов), Idle —
// время ожидания следующего запроса на keep-alive соединении.
const (
	readHeaderTimeout = 5 * time.Second
	readTimeout       = 10 * time.Second
	writeTimeout      = 10 * time.Second
	idleTimeout       = 60 * time.Second
)

// shutdownTimeout — максимальное время graceful Shutdown по отзыву ctx.
const shutdownTimeout = 5 * time.Second

// Pinger — проверка живости БД; *pgxpool.Pool удовлетворяет интерфейс.
type Pinger interface {
	Ping(ctx context.Context) error
}

// Server — HTTP-сервер здоровья.
type Server struct {
	srv  *http.Server
	addr string
	log  *slog.Logger
}

// NewServer создаёт сервер здоровья на порту port:
//   - GET /healthz — liveness: процесс жив → 200 {"status": "ok"};
//   - GET /readyz — readiness: ping БД (pinger) + флаг готовности
//     AMQP (amqpReady): 200 {"status": "ok"} или 503
//     {"status": "unhealthy"};
//   - /debug/pprof/* — если pprofEnabled.
//
// pinger или amqpReady могут быть nil — соответствующая проверка
// пропускается.
func NewServer(port int, pinger Pinger, amqpReady func() bool, pprofEnabled bool, log *slog.Logger) *Server {
	addr := fmt.Sprintf(":%d", port)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeStatus(w, http.StatusOK)
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		code := http.StatusOK
		if pinger != nil {
			ctx, cancel := context.WithTimeout(r.Context(), dbPingTimeout)
			err := pinger.Ping(ctx)
			cancel()
			if err != nil {
				code = http.StatusServiceUnavailable
			}
		}
		if code == http.StatusOK && amqpReady != nil && !amqpReady() {
			code = http.StatusServiceUnavailable
		}
		writeStatus(w, code)
	})
	if pprofEnabled {
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	}

	return &Server{
		addr: addr,
		log:  log,
		srv: &http.Server{
			Addr:              addr,
			Handler:           mux,
			ReadHeaderTimeout: readHeaderTimeout,
			ReadTimeout:       readTimeout,
			WriteTimeout:      writeTimeout,
			IdleTimeout:       idleTimeout,
		},
	}
}

// Run запускает сервер и блокируется до отмены ctx; после отмены
// выполняет graceful Shutdown и возвращает nil.
func (s *Server) Run(ctx context.Context) error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("health: listen %s: %w", s.addr, err)
	}
	s.log.Info("Health server started", "addr", s.addr)

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := s.srv.Shutdown(shutdownCtx); err != nil {
			s.log.Error("Health server shutdown failed", "error", err)
		}
	}()

	if err := s.srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("health: serve: %w", err)
	}
	s.log.Info("Health server stopped")
	return nil
}

type statusResponse struct {
	Status string `json:"status"`
}

// writeStatus — JSON-ответ {"status": "ok"|"unhealthy"} через
// json.Marshal (без завершающего \n, как writeJSON API).
func writeStatus(w http.ResponseWriter, code int) {
	status := "ok"
	if code != http.StatusOK {
		status = "unhealthy"
	}
	b, err := json.Marshal(statusResponse{Status: status})
	if err != nil {
		// Тип ответа фиксированный (литеральная строка), ошибка
		// маршалинга невозможна; на случай теоретической — 500 без тела.
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(b)
}
