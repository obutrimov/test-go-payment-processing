package health

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// pingerFake — поддельная зависимость Pinger: фиксированная ошибка и
// счётчик вызовов (атомарный, тест гоняется с -race).
type pingerFake struct {
	err   error
	calls atomic.Int64
}

func (f *pingerFake) Ping(_ context.Context) error {
	f.calls.Add(1)
	return f.err
}

// testLog — логгер без вывода.
func testLog() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

// handler — только HTTP-обработчик NewServer: Run не вызывается, реальных
// портов и задержек нет, запросы идут через httptest.NewRecorder.
func handler(t *testing.T, pinger Pinger, amqpReady func() bool, pprofEnabled bool) http.Handler {
	t.Helper()
	return NewServer(0, pinger, amqpReady, pprofEnabled, testLog()).srv.Handler
}

func get(t *testing.T, h http.Handler, path string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// exactBody сравнивает тело ответа побайтово: JSON пишется через
// json.Marshal, завершающего перевода строки нет.
func exactBody(t *testing.T, rec *httptest.ResponseRecorder, want string) {
	t.Helper()
	if got := rec.Body.String(); got != want {
		t.Errorf("тело = %q, ожидаю %q", got, want)
	}
}

// errDB — ошибка пинга с деталями, которые не должны попасть в тело ответа.
var errDB = errors.New("ping failed: dsn postgres://user:secret@10.0.0.5:5432/payments")

func TestHealthz(t *testing.T) {
	rec := get(t, handler(t, nil, nil, false), "/healthz")

	if rec.Code != http.StatusOK {
		t.Fatalf("статус = %d, ожидаю 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, ожидаю application/json", ct)
	}
	exactBody(t, rec, `{"status":"ok"}`)
}

func TestReadyz(t *testing.T) {
	cases := []struct {
		name      string
		pinger    Pinger
		amqpReady func() bool
		wantCode  int
		wantBody  string
	}{
		{"ping ok, amqp готов", &pingerFake{}, func() bool { return true }, http.StatusOK, `{"status":"ok"}`},
		{"ping ok, amqp не готов", &pingerFake{}, func() bool { return false }, http.StatusServiceUnavailable, `{"status":"unhealthy"}`},
		{"ping ok, amqp nil", &pingerFake{}, nil, http.StatusOK, `{"status":"ok"}`},
		{"ping err, amqp готов", &pingerFake{err: errDB}, func() bool { return true }, http.StatusServiceUnavailable, `{"status":"unhealthy"}`},
		{"ping err, amqp не готов", &pingerFake{err: errDB}, func() bool { return false }, http.StatusServiceUnavailable, `{"status":"unhealthy"}`},
		{"pinger nil, amqp готов", nil, func() bool { return true }, http.StatusOK, `{"status":"ok"}`},
		{"pinger nil, amqp nil", nil, nil, http.StatusOK, `{"status":"ok"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := get(t, handler(t, tc.pinger, tc.amqpReady, false), "/readyz")

			if rec.Code != tc.wantCode {
				t.Fatalf("статус = %d, ожидаю %d; тело: %s", rec.Code, tc.wantCode, rec.Body.String())
			}
			exactBody(t, rec, tc.wantBody)
			if strings.Contains(rec.Body.String(), "secret") || strings.Contains(rec.Body.String(), "dsn") {
				t.Errorf("детали ошибки утекли в тело: %s", rec.Body.String())
			}
			if pf, ok := tc.pinger.(*pingerFake); ok {
				if n := pf.calls.Load(); n != 1 {
					t.Errorf("вызовов Ping = %d, ожидаю 1", n)
				}
			}
		})
	}
}

func TestPprofRoute(t *testing.T) {
	t.Run("включено", func(t *testing.T) {
		h := handler(t, nil, nil, true)

		rec := get(t, h, "/debug/pprof/")
		if rec.Code != http.StatusOK {
			t.Fatalf("статус = %d, ожидаю 200", rec.Code)
		}
		if !strings.Contains(rec.Body.String(), "profiles") {
			t.Errorf("ожидаю индекс pprof-профилей, тело: %s", rec.Body.String())
		}

		rec = get(t, h, "/debug/pprof/cmdline")
		if rec.Code != http.StatusOK {
			t.Errorf("статус /debug/pprof/cmdline = %d, ожидаю 200", rec.Code)
		}
	})

	t.Run("выключено", func(t *testing.T) {
		rec := get(t, handler(t, nil, nil, false), "/debug/pprof/")
		if rec.Code != http.StatusNotFound {
			t.Fatalf("статус = %d, ожидаю 404", rec.Code)
		}
	})
}
