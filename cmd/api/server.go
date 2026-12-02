package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"
)

// Таймауты HTTP-сервера (спецификация §14.2: per-request ограничения):
// ReadHeaderTimeout — защита от Slowloris, Read/Write — границы жизни
// одного запроса, Idle — время ожидания следующего запроса на keep-alive
// соединении.
const (
	readHeaderTimeout = 5 * time.Second
	readTimeout       = 10 * time.Second
	writeTimeout      = 10 * time.Second
	idleTimeout       = 60 * time.Second

	// shutdownTimeout — предел graceful Shutdown по отзыву ctx: дольше
	// принудительно рвём оставшиеся соединения.
	shutdownTimeout = 5 * time.Second
)

// runServer запускает HTTP-сервер на порту port и блокируется до отмены
// ctx; после отмены — graceful Shutdown с таймаутом (новые запросы
// не принимаются, в работе — завершаются). Пул БД закрывает вызывающий
// после возврата из runServer.
func runServer(ctx context.Context, port int, handler http.Handler, log *slog.Logger) error {
	addr := fmt.Sprintf(":%d", port)

	srv := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
	}

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("api: listen %s: %w", addr, err)
	}

	log.Info("API service starting", "addr", addr)

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			log.Error("API server shutdown failed", "error", err)
		}
	}()

	if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("api: serve: %w", err)
	}
	log.Info("API service stopped")
	return nil
}
