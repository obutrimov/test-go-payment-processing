package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// discardLog — логгер без вывода: логи сервера тестам не нужны.
func discardLog() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

// newTestMux — тот же набор маршрутов, что в run() (main.go), поверх
// общего хранилища; реальные порты и TCP не используются.
func newTestMux(store *storage) http.Handler {
	log := discardLog()
	mux := http.NewServeMux()
	mux.HandleFunc("POST /webhook", receiveWebhook(store, log))
	mux.HandleFunc("POST /webhook/fail", failWebhook(store, log))
	mux.HandleFunc("GET /webhooks", listWebhooks(store))
	return mux
}

// do — запрос к mux через httptest.NewRecorder; headers — строки "Key: value".
func do(t *testing.T, h http.Handler, method, path, body string, headers ...string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	for _, hdr := range headers {
		k, v, ok := strings.Cut(hdr, ":")
		if !ok {
			t.Fatalf("заголовок %q: отсутствует ':'", hdr)
		}
		req.Header.Set(strings.TrimSpace(k), strings.TrimSpace(v))
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// exactBody сравнивает тело ответа без завершающего перевода строки,
// который добавляет json.Encoder.
func exactBody(t *testing.T, rec *httptest.ResponseRecorder, want string) {
	t.Helper()
	got := strings.TrimSuffix(rec.Body.String(), "\n")
	if got != want {
		t.Errorf("тело = %q, ожидаю %q", got, want)
	}
}

// listRecords — GET /webhooks с разбором ответа.
func listRecords(t *testing.T, h http.Handler) []webhook {
	t.Helper()
	rec := do(t, h, http.MethodGet, "/webhooks", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /webhooks: статус = %d, ожидаю 200", rec.Code)
	}
	var out []webhook
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("GET /webhooks: ответ не JSON: %v; тело: %s", err, rec.Body.String())
	}
	return out
}

func TestReceiveWebhook(t *testing.T) {
	mux := newTestMux(newStorage())

	rec := do(t, mux, http.MethodPost, "/webhook",
		`{"event":"payment.succeeded","amount":"100.00"}`,
		"Content-Type: application/json", "X-Test: abc")

	if rec.Code != http.StatusOK {
		t.Fatalf("статус = %d, ожидаю 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, ожидаю application/json", ct)
	}
	exactBody(t, rec, `{"received":true}`)

	recs := listRecords(t, mux)
	if len(recs) != 1 {
		t.Fatalf("записей = %d, ожидаю 1", len(recs))
	}
	body, ok := recs[0].Body.(map[string]any)
	if !ok {
		t.Fatalf("тело записи не распарсено в объект: %T", recs[0].Body)
	}
	if body["event"] != "payment.succeeded" || body["amount"] != "100.00" {
		t.Errorf("тело записи = %v, ожидаю сохранённый payload", body)
	}
	if got := recs[0].Headers["x-test"]; got != "abc" {
		t.Errorf("заголовок x-test = %q, ожидаю abc (ключи в нижнем регистре)", got)
	}
	at, err := time.Parse(time.RFC3339, recs[0].ReceivedAt)
	if err != nil {
		t.Fatalf("received_at не в RFC3339: %q: %v", recs[0].ReceivedAt, err)
	}
	if at.Location() != time.UTC {
		t.Errorf("received_at не UTC: %q", recs[0].ReceivedAt)
	}
}

func TestReceiveWebhookInvalidJSONBody(t *testing.T) {
	mux := newTestMux(newStorage())

	rec := do(t, mux, http.MethodPost, "/webhook", "not-a-json")
	if rec.Code != http.StatusOK {
		t.Fatalf("статус = %d, ожидаю 200: dev-инструмент не должен падать на невалидном JSON", rec.Code)
	}

	recs := listRecords(t, mux)
	if len(recs) != 1 {
		t.Fatalf("записей = %d, ожидаю 1", len(recs))
	}
	if got, ok := recs[0].Body.(string); !ok || got != "not-a-json" {
		t.Errorf("тело записи = %v, ожидаю сырую строку \"not-a-json\"", recs[0].Body)
	}
}

func TestFailWebhook(t *testing.T) {
	mux := newTestMux(newStorage())

	rec := do(t, mux, http.MethodPost, "/webhook/fail", `{"n":1}`)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("статус = %d, ожидаю 500", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, ожидаю application/json", ct)
	}
	exactBody(t, rec, `{"detail":"Webhook receiver unavailable (emulated)"}`)

	// Fail-ветка сохраняет запись в тот же буфер.
	recs := listRecords(t, mux)
	if len(recs) != 1 {
		t.Fatalf("записей = %d, ожидаю 1: запись fail-ветки не сохранена", len(recs))
	}
	body, ok := recs[0].Body.(map[string]any)
	if !ok || body["n"] != float64(1) {
		t.Errorf("тело записи = %v, ожидаю сохранённый payload", recs[0].Body)
	}
}

func TestListWebhooks(t *testing.T) {
	t.Run("пусто", func(t *testing.T) {
		mux := newTestMux(newStorage())
		rec := do(t, mux, http.MethodGet, "/webhooks", "")
		if rec.Code != http.StatusOK {
			t.Fatalf("статус = %d, ожидаю 200", rec.Code)
		}
		exactBody(t, rec, `[]`)
	})

	t.Run("новые первыми", func(t *testing.T) {
		mux := newTestMux(newStorage())
		do(t, mux, http.MethodPost, "/webhook", `{"seq":1}`)
		do(t, mux, http.MethodPost, "/webhook", `{"seq":2}`)

		recs := listRecords(t, mux)
		want := []int{2, 1}
		if len(recs) != len(want) {
			t.Fatalf("записей = %d, ожидаю %d", len(recs), len(want))
		}
		for i, rec := range recs {
			body, ok := rec.Body.(map[string]any)
			if !ok || body["seq"] != float64(want[i]) {
				t.Errorf("запись[%d].seq = %v, ожидаю %d", i, rec.Body, want[i])
			}
		}
	})
}

func TestWebhookRingBuffer(t *testing.T) {
	mux := newTestMux(newStorage())

	const total = capacity + 1 // 101-я запись вытесняет первую
	for i := 1; i <= total; i++ {
		rec := do(t, mux, http.MethodPost, "/webhook", fmt.Sprintf(`{"seq":%d}`, i))
		if rec.Code != http.StatusOK {
			t.Fatalf("POST #%d: статус = %d, ожидаю 200", i, rec.Code)
		}
	}

	recs := listRecords(t, mux)
	if len(recs) != capacity {
		t.Fatalf("записей = %d, ожидаю %d (размер кольцевого буфера)", len(recs), capacity)
	}
	// Новые первыми: самая свежая запись в начале, самая старая (seq=1) вытеснена.
	for i, rec := range recs {
		want := total - i
		body, ok := rec.Body.(map[string]any)
		if !ok || body["seq"] != float64(want) {
			t.Fatalf("запись[%d].seq = %v, ожидаю %d", i, rec.Body, want)
		}
	}
}

func TestMaskSensitiveHeaders(t *testing.T) {
	in := map[string]string{
		"authorization": "Bearer secret-token",
		"x-api-key":     "api-secret",
		"cookie":        "session=abc",
		"set-cookie":    "a=b",
		"content-type":  "application/json",
		"x-test":        "visible",
	}
	got := maskSensitiveHeaders(in)

	for _, k := range []string{"authorization", "x-api-key", "cookie", "set-cookie"} {
		if got[k] != maskedHeaderValue {
			t.Errorf("%s = %q, ожидаю %q", k, got[k], maskedHeaderValue)
		}
	}
	if got["content-type"] != "application/json" || got["x-test"] != "visible" {
		t.Errorf("нечувствительные заголовки не должны меняться: %+v", got)
	}
}

func TestReceiveWebhookMasksSensitiveHeaders(t *testing.T) {
	mux := newTestMux(newStorage())

	rec := do(t, mux, http.MethodPost, "/webhook", `{"n":1}`,
		"Authorization: Bearer secret", "X-API-Key: api-secret",
		"Cookie: session=abc", "X-Test: visible")

	if rec.Code != http.StatusOK {
		t.Fatalf("статус = %d, ожидаю 200", rec.Code)
	}

	recs := listRecords(t, mux)
	if len(recs) != 1 {
		t.Fatalf("записей = %d, ожидаю 1", len(recs))
	}
	h := recs[0].Headers
	for _, k := range []string{"authorization", "x-api-key", "cookie"} {
		if h[k] != maskedHeaderValue {
			t.Errorf("сохранённый %s = %q, ожидаю %q", k, h[k], maskedHeaderValue)
		}
	}
	if h["x-test"] != "visible" {
		t.Errorf("x-test = %q, ожидаю visible", h["x-test"])
	}
	// Тело не маскируется — цель devtools.
	body, ok := recs[0].Body.(map[string]any)
	if !ok || body["n"] != float64(1) {
		t.Errorf("тело записи = %v, ожидаю сохранённый payload", recs[0].Body)
	}
}

func TestReceiveWebhookBodyTooLarge(t *testing.T) {
	mux := newTestMux(newStorage())

	rec := do(t, mux, http.MethodPost, "/webhook",
		strings.Repeat("a", maxRequestBodyBytes+1), "Content-Type: application/json")

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("статус = %d, ожидаю 413", rec.Code)
	}
	exactBody(t, rec, `{"detail":"Request body too large"}`)

	if recs := listRecords(t, mux); len(recs) != 0 {
		t.Errorf("записей = %d, ожидаю 0: превысившее лимит тело не сохраняется", len(recs))
	}
}

func TestReceiveWebhookBodyAtLimit(t *testing.T) {
	mux := newTestMux(newStorage())

	// Граница: ровно maxRequestBodyBytes байт принимается.
	rec := do(t, mux, http.MethodPost, "/webhook",
		strings.Repeat("a", maxRequestBodyBytes), "Content-Type: application/json")

	if rec.Code != http.StatusOK {
		t.Fatalf("статус = %d, ожидаю 200 для тела ровно в лимит", rec.Code)
	}
	if recs := listRecords(t, mux); len(recs) != 1 {
		t.Fatalf("записей = %d, ожидаю 1", len(recs))
	}
}

func TestWebhookConcurrentAccess(t *testing.T) {
	const goroutines = 20
	mux := newTestMux(newStorage())

	var wg sync.WaitGroup
	errs := make(chan error, goroutines*2)
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			rec := do(t, mux, http.MethodPost, "/webhook", fmt.Sprintf(`{"seq":%d}`, n))
			if rec.Code != http.StatusOK {
				errs <- fmt.Errorf("POST: статус = %d, ожидаю 200", rec.Code)
				return
			}
			// Чтение вперемешку с записью: гоняется с -race.
			lrec := do(t, mux, http.MethodGet, "/webhooks", "")
			if lrec.Code != http.StatusOK {
				errs <- fmt.Errorf("GET /webhooks: статус = %d, ожидаю 200", lrec.Code)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}

	recs := listRecords(t, mux)
	if len(recs) != goroutines {
		t.Fatalf("записей = %d, ожидаю %d: часть записей потеряна", len(recs), goroutines)
	}
}
