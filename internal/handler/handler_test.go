package handler

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"payment-processing/internal/domain"
	"payment-processing/internal/repository"
	"payment-processing/internal/service"
)

const (
	testAPIKey  = "test-api-key"
	testIDemKey = "idem-key-1"

	// Тела запросов для POST /api/v1/payments.
	minimalBody = `{"amount":"10.00","currency":"USD","webhook_url":"https://example.com/wh"}`
	descBody    = `{"amount":"1500.5","currency":"RUB","description":"order-1","webhook_url":"https://example.com/wh"}`
	metaBody    = `{"amount":"1500.5","currency":"RUB","metadata":{"sku":"A-100"},"webhook_url":"https://example.com/wh"}`
	fullBody    = `{"amount":"1500.5","currency":"RUB","description":"order-1","metadata":{"sku":"A-100"},"webhook_url":"https://example.com/wh"}`
)

// testTime — фиксированная метка, имитирующая defaults БД для
// created_at/updated_at: реального времени в тестах нет.
var testTime = time.Date(2026, 11, 15, 12, 30, 45, 0, time.UTC)

// TestUtcTimeMarshalJSON — формат меток pydantic: 6 знаков микросекунд
// при µs != 0, без дробной части при µs == 0, суффикс Z.
func TestUtcTimeMarshalJSON(t *testing.T) {
	cases := []struct {
		name string
		in   time.Time
		want string
	}{
		{"с микросекундами", time.Date(2026, 11, 26, 15, 19, 39, 817240000, time.UTC), `"2026-11-26T15:19:39.817240Z"`},
		{"без микросекунд", time.Date(2026, 11, 26, 15, 19, 39, 0, time.UTC), `"2026-11-26T15:19:39Z"`},
		{"нули в начале дробной части", time.Date(2026, 11, 26, 15, 19, 39, 500000, time.UTC), `"2026-11-26T15:19:39.000500Z"`},
		{"не-UTC зона приводится к UTC", time.Date(2026, 11, 26, 17, 19, 39, 817240000, time.FixedZone("UTC+2", 7200)), `"2026-11-26T15:19:39.817240Z"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := utcTime(tc.in).MarshalJSON()
			if err != nil {
				t.Fatalf("MarshalJSON вернул ошибку: %v", err)
			}
			if string(got) != tc.want {
				t.Errorf("MarshalJSON(%v) = %s, ожидаю %s", tc.in, got, tc.want)
			}
		})
	}
}

// pingerFake — fake Pinger для GET /health.
type pingerFake struct {
	err   error
	calls int
}

func (f *pingerFake) Ping(_ context.Context) error {
	f.calls++
	return f.err
}

// paymentRepoFake — fake repository.PaymentRepository для
// service.PaymentService; создаваемые записи получают testTime
// (имитация defaults БД).
type paymentRepoFake struct {
	created    *domain.Payment
	outbox     *domain.Outbox
	createErr  error
	getPayment *domain.Payment
	getErr     error
	keyPayment *domain.Payment
	keyErr     error
}

func (f *paymentRepoFake) CreateWithOutbox(_ context.Context, p *domain.Payment, o *domain.Outbox) error {
	if f.createErr != nil {
		return f.createErr
	}
	p.CreatedAt = testTime
	p.UpdatedAt = testTime
	f.created, f.outbox = p, o
	return nil
}

func (f *paymentRepoFake) GetByID(_ context.Context, _ uuid.UUID) (*domain.Payment, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	return f.getPayment, nil
}

func (f *paymentRepoFake) GetByIdempotencyKey(_ context.Context, _ string) (*domain.Payment, error) {
	if f.keyErr != nil {
		return nil, f.keyErr
	}
	return f.keyPayment, nil
}

func (f *paymentRepoFake) CompleteIfPending(_ context.Context, _ uuid.UUID, _ domain.PaymentStatus) (*domain.Payment, error) {
	return f.getPayment, nil
}

// newTestHandler собирает роутер с fake-зависимостями.
func newTestHandler(repo repository.PaymentRepository, pinger Pinger) http.Handler {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	return NewRouter(testAPIKey, service.NewPaymentService(repo), pinger, log)
}

// doReq — синхронный запрос к хендлеру; пустые apiKey/idemKey —
// заголовок не ставится. Тело (непустой body) уходит с
// Content-Type application/json — контракт POST /api/v1/payments.
func doReq(t *testing.T, h http.Handler, method, target, body, apiKey, idemKey string) *httptest.ResponseRecorder {
	t.Helper()
	ct := ""
	if body != "" {
		ct = "application/json"
	}
	return doReqCT(t, h, method, target, body, ct, apiKey, idemKey)
}

// doReqCT — то же, что doReq, но с явным Content-Type
// ("" — заголовок не ставится).
func doReqCT(t *testing.T, h http.Handler, method, target, body, ct, apiKey, idemKey string) *httptest.ResponseRecorder {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, target, reader)
	if ct != "" {
		req.Header.Set("Content-Type", ct)
	}
	if apiKey != "" {
		req.Header.Set("X-API-Key", apiKey)
	}
	if idemKey != "" {
		req.Header.Set("Idempotency-Key", idemKey)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// jsonBody — тело ответа; завершающий перевод строки обрезается на
// случай, если появится (JSON-тела пишутся без \n, см. writeJSON).
func jsonBody(rec *httptest.ResponseRecorder) string {
	return strings.TrimSuffix(rec.Body.String(), "\n")
}

// locJSON — JSON-массив элементов loc (например ["body","1"]).
func locJSON(loc []string) string {
	parts := make([]string, len(loc))
	for i, s := range loc {
		parts[i] = `"` + s + `"`
	}
	return "[" + strings.Join(parts, ",") + "]"
}

func TestHealth(t *testing.T) {
	t.Run("ping ok — 200", func(t *testing.T) {
		pinger := &pingerFake{}
		rec := doReq(t, newTestHandler(&paymentRepoFake{}, pinger), http.MethodGet, "/health", "", "", "")

		if rec.Code != http.StatusOK {
			t.Fatalf("статус = %d, ожидаю 200, тело: %s", rec.Code, rec.Body.String())
		}
		if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
			t.Errorf("Content-Type = %q, ожидаю application/json", ct)
		}
		if got := jsonBody(rec); got != `{"status":"ok"}` {
			t.Errorf("тело = %s, ожидаю {\"status\":\"ok\"}", got)
		}
		if pinger.calls != 1 {
			t.Errorf("Ping вызван %d раз, ожидаю 1", pinger.calls)
		}
	})

	t.Run("ping error — 503 без деталей ошибки", func(t *testing.T) {
		rec := doReq(t, newTestHandler(&paymentRepoFake{}, &pingerFake{err: errors.New("db down: dsn=postgres://secret@db")}),
			http.MethodGet, "/health", "", "", "")

		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("статус = %d, ожидаю 503", rec.Code)
		}
		if got := jsonBody(rec); got != `{"status":"unhealthy"}` {
			t.Errorf("тело = %s, ожидаю {\"status\":\"unhealthy\"}", got)
		}
		if strings.Contains(rec.Body.String(), "dsn") || strings.Contains(rec.Body.String(), "secret") {
			t.Error("в теле ответа утекают детали ошибки")
		}
	})
}

func TestRequireAPIKey(t *testing.T) {
	for _, tc := range []struct {
		name string
		key  string
	}{
		{"нет ключа", ""},
		{"неверный ключ", "wrong-key"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &paymentRepoFake{}
			rec := doReq(t, newTestHandler(repo, &pingerFake{}),
				http.MethodPost, "/api/v1/payments", minimalBody, tc.key, testIDemKey)

			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("статус = %d, ожидаю 401, тело: %s", rec.Code, rec.Body.String())
			}
			if got := jsonBody(rec); got != `{"detail":"Invalid or missing API Key"}` {
				t.Errorf("тело = %s, ожидаю точный detail 401", got)
			}
			if repo.created != nil {
				t.Error("хендлер вызвал сервис при 401")
			}
		})
	}
}

// paymentAcceptedResponse — схема ответа POST /api/v1/payments.
type paymentAcceptedResponse struct {
	PaymentID string `json:"payment_id"`
	Status    string `json:"status"`
	CreatedAt string `json:"created_at"`
}

// decodeAccepted разбирает ответ и проверяет схему: ровно три поля.
func decodeAccepted(t *testing.T, rec *httptest.ResponseRecorder) paymentAcceptedResponse {
	t.Helper()
	var keys map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &keys); err != nil {
		t.Fatalf("ответ не JSON: %v; тело: %s", err, rec.Body.String())
	}
	if len(keys) != 3 {
		t.Errorf("в ответе %d полей, ожидаю ровно payment_id/status/created_at: %s", len(keys), rec.Body.String())
	}
	var got paymentAcceptedResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("ответ не JSON: %v", err)
	}
	return got
}

// checkAccepted — общая проверка ответа 202/200: схема, статус
// pending (для нового платежа), created_at — метка pydantic
// (UTC, суффикс Z, 6 знаков микросекунд при их наличии).
func checkAccepted(t *testing.T, rec *httptest.ResponseRecorder, wantID uuid.UUID) {
	t.Helper()
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, ожидаю application/json", ct)
	}
	got := decodeAccepted(t, rec)
	if got.PaymentID != wantID.String() {
		t.Errorf("payment_id = %q, ожидаю %q", got.PaymentID, wantID.String())
	}
	if _, err := uuid.Parse(got.PaymentID); err != nil {
		t.Errorf("payment_id не UUID: %v", err)
	}
	if got.Status != "pending" {
		t.Errorf("status = %q, ожидаю lowercase \"pending\"", got.Status)
	}
	wantTS := "2026-11-15T12:30:45Z"
	if got.CreatedAt != wantTS {
		t.Errorf("created_at = %q, ожидаю метку pydantic %q", got.CreatedAt, wantTS)
	}
	if !strings.HasSuffix(got.CreatedAt, "Z") {
		t.Errorf("created_at = %q не в UTC (нет суффикса Z)", got.CreatedAt)
	}
	if _, err := time.Parse(time.RFC3339, got.CreatedAt); err != nil {
		t.Errorf("created_at = %q не RFC3339: %v", got.CreatedAt, err)
	}
}

func TestCreatePayment(t *testing.T) {
	t.Run("202 минимальное тело", func(t *testing.T) {
		repo := &paymentRepoFake{}
		rec := doReq(t, newTestHandler(repo, &pingerFake{}),
			http.MethodPost, "/api/v1/payments", minimalBody, testAPIKey, testIDemKey)

		if rec.Code != http.StatusAccepted {
			t.Fatalf("статус = %d, ожидаю 202, тело: %s", rec.Code, rec.Body.String())
		}
		checkAccepted(t, rec, repo.created.ID)
	})

	t.Run("202 с description", func(t *testing.T) {
		repo := &paymentRepoFake{}
		rec := doReq(t, newTestHandler(repo, &pingerFake{}),
			http.MethodPost, "/api/v1/payments", descBody, testAPIKey, testIDemKey)

		if rec.Code != http.StatusAccepted {
			t.Fatalf("статус = %d, ожидаю 202, тело: %s", rec.Code, rec.Body.String())
		}
		checkAccepted(t, rec, repo.created.ID)
		if repo.created.Description == nil || *repo.created.Description != "order-1" {
			t.Errorf("description не сохранён: %v", repo.created.Description)
		}
		if repo.created.Metadata != nil {
			t.Errorf("metadata должен быть пустым, фактически %s", repo.created.Metadata)
		}
	})

	t.Run("202 с metadata", func(t *testing.T) {
		repo := &paymentRepoFake{}
		rec := doReq(t, newTestHandler(repo, &pingerFake{}),
			http.MethodPost, "/api/v1/payments", metaBody, testAPIKey, testIDemKey)

		if rec.Code != http.StatusAccepted {
			t.Fatalf("статус = %d, ожидаю 202, тело: %s", rec.Code, rec.Body.String())
		}
		checkAccepted(t, rec, repo.created.ID)
		if string(repo.created.Metadata) != `{"sku":"A-100"}` {
			t.Errorf("metadata = %s, ожидаю {\"sku\":\"A-100\"}", repo.created.Metadata)
		}
	})

	t.Run("202 с числовым amount — нормализация к двум знакам", func(t *testing.T) {
		repo := &paymentRepoFake{}
		rec := doReq(t, newTestHandler(repo, &pingerFake{}),
			http.MethodPost, "/api/v1/payments",
			`{"amount":1500.5,"currency":"RUB","webhook_url":"https://example.com/wh"}`, testAPIKey, testIDemKey)

		if rec.Code != http.StatusAccepted {
			t.Fatalf("статус = %d, ожидаю 202, тело: %s", rec.Code, rec.Body.String())
		}
		checkAccepted(t, rec, repo.created.ID)
		if repo.created.Amount != "1500.50" {
			t.Errorf("Amount = %q, ожидаю каноническую форму %q", repo.created.Amount, "1500.50")
		}
	})

	// Семантика FastAPI: JSON разбирается, если Content-Type отсутствует,
	// равен application/json (в любом регистре, с параметрами) или
	// заканчивается на +json; любой иной тип — тело не парсится и
	// приходит «сырым» в модель.
	// Формы amount (F22): эталон принимает после нормализации.
	t.Run("202 формы amount — каноническая запись в платеже", func(t *testing.T) {
		cases := []struct {
			name   string
			amount string
			want   string
		}{
			{"экспонента", `"1e3"`, "1000.00"},
			{"ведущая точка", `".5"`, "0.50"},
			{"знак плюс", `"+10"`, "10.00"},
			{"пробелы по краям", `" 10 "`, "10.00"},
			{"лишние нули", `"10.500"`, "10.50"},
			{"числовая форма 1e3", `1e3`, "1000.00"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				repo := &paymentRepoFake{}
				rec := doReq(t, newTestHandler(repo, &pingerFake{}),
					http.MethodPost, "/api/v1/payments",
					`{"amount":`+tc.amount+`,"currency":"RUB","webhook_url":"https://example.com/wh"}`,
					testAPIKey, testIDemKey)

				if rec.Code != http.StatusAccepted {
					t.Fatalf("статус = %d, ожидаю 202, тело: %s", rec.Code, rec.Body.String())
				}
				if repo.created.Amount != tc.want {
					t.Errorf("Amount = %q, ожидаю %q", repo.created.Amount, tc.want)
				}
			})
		}

		// 10.505 — осознанное отступление: эталон тихо скругляет деньги
		// в NUMERIC(12,2), здесь — 422.
		t.Run("три знака после точки — 422", func(t *testing.T) {
			rec := doReq(t, newTestHandler(&paymentRepoFake{}, &pingerFake{}),
				http.MethodPost, "/api/v1/payments",
				`{"amount":"10.505","currency":"RUB","webhook_url":"https://example.com/wh"}`,
				testAPIKey, testIDemKey)

			if rec.Code != http.StatusUnprocessableEntity {
				t.Fatalf("статус = %d, ожидаю 422, тело: %s", rec.Code, rec.Body.String())
			}
			want := `{"detail":[{"loc":["body","amount"],"msg":"Decimal input should have no more than 2 decimal places","type":"decimal_max_places"}]}`
			if got := jsonBody(rec); got != want {
				t.Errorf("тело = %s, ожидаю %s", got, want)
			}
		})
	})

	t.Run("Content-Type — парсинг JSON (F20)", func(t *testing.T) {
		ok := []struct {
			name string
			ct   string
		}{
			{"заголовок не задан", ""},
			{"application/json", "application/json"},
			{"с параметром", "application/json; foo=bar"},
			{"пустой параметр", "application/json; charset"},
			{"с charset", "application/json; charset=utf-8"},
			{"иной регистр", "Application/JSON; Charset=UTF-8"},
			{"+json", "application/vnd.api+json"},
		}
		for _, tc := range ok {
			t.Run(tc.name, func(t *testing.T) {
				repo := &paymentRepoFake{}
				rec := doReqCT(t, newTestHandler(repo, &pingerFake{}),
					http.MethodPost, "/api/v1/payments", minimalBody, tc.ct, testAPIKey, testIDemKey)

				if rec.Code != http.StatusAccepted {
					t.Fatalf("статус = %d, ожидаю 202, тело: %s", rec.Code, rec.Body.String())
				}
				checkAccepted(t, rec, repo.created.ID)
			})
		}

		bad := []struct {
			name string
			ct   string
		}{
			{"text/plain", "text/plain"},
			{"application/xml", "application/xml"},
		}
		for _, tc := range bad {
			t.Run(tc.name, func(t *testing.T) {
				repo := &paymentRepoFake{}
				rec := doReqCT(t, newTestHandler(repo, &pingerFake{}),
					http.MethodPost, "/api/v1/payments", minimalBody, tc.ct, testAPIKey, testIDemKey)

				if rec.Code != http.StatusUnprocessableEntity {
					t.Fatalf("статус = %d, ожидаю 422, тело: %s", rec.Code, rec.Body.String())
				}
				want := `{"detail":[{"loc":["body"],"msg":"Input should be a valid dictionary or object to extract fields from","type":"model_attributes_type"}]}`
				if got := jsonBody(rec); got != want {
					t.Errorf("тело = %s, ожидаю %s", got, want)
				}
				if repo.created != nil {
					t.Error("хендлер вызвал сервис при 422")
				}
			})
		}
	})

	t.Run("нет Idempotency-Key — 422", func(t *testing.T) {
		rec := doReq(t, newTestHandler(&paymentRepoFake{}, &pingerFake{}),
			http.MethodPost, "/api/v1/payments", minimalBody, testAPIKey, "")

		if rec.Code != http.StatusUnprocessableEntity {
			t.Fatalf("статус = %d, ожидаю 422, тело: %s", rec.Code, rec.Body.String())
		}
		want := `{"detail":[{"loc":["header","Idempotency-Key"],"msg":"Field required","type":"missing"}]}`
		if got := jsonBody(rec); got != want {
			t.Errorf("тело = %s, ожидаю %s", got, want)
		}
	})

	// Тексты и типы — точные строки pydantic (pydantic-core 2.46.4),
	// сверенные с эталоном; сравнение loc — точное, по элементам.
	t.Run("422 таблица нарушений валидации", func(t *testing.T) {
		cases := []struct {
			name string
			body string
			loc  []string
			msg  string
			typ  string
		}{
			{
				name: `amount "0"`,
				body: `{"amount":"0","currency":"RUB","webhook_url":"https://example.com/wh"}`,
				loc:  []string{"body", "amount"},
				msg:  "Input should be greater than 0",
				typ:  "greater_than",
			},
			{
				name: `amount "-5.00"`,
				body: `{"amount":"-5.00","currency":"RUB","webhook_url":"https://example.com/wh"}`,
				loc:  []string{"body", "amount"},
				msg:  "Input should be greater than 0",
				typ:  "greater_than",
			},
			{
				name: `amount "100000000.00"`,
				body: `{"amount":"100000000.00","currency":"RUB","webhook_url":"https://example.com/wh"}`,
				loc:  []string{"body", "amount"},
				msg:  "Input should be less than or equal to 99999999.99",
				typ:  "less_than_equal",
			},
			{
				name: `amount "10.555"`,
				body: `{"amount":"10.555","currency":"RUB","webhook_url":"https://example.com/wh"}`,
				loc:  []string{"body", "amount"},
				msg:  "Decimal input should have no more than 2 decimal places",
				typ:  "decimal_max_places",
			},
			{
				// Числовая форма принимается (эталон pydantic Decimal),
				// но валидируется теми же правилами, что строка.
				name: `amount числом, три знака после точки`,
				body: `{"amount":10.555,"currency":"RUB","webhook_url":"https://example.com/wh"}`,
				loc:  []string{"body", "amount"},
				msg:  "Decimal input should have no more than 2 decimal places",
				typ:  "decimal_max_places",
			},
			{
				name: `amount "1e-7"`,
				body: `{"amount":"1e-7","currency":"RUB","webhook_url":"https://example.com/wh"}`,
				loc:  []string{"body", "amount"},
				msg:  "Decimal input should have no more than 2 decimal places",
				typ:  "decimal_max_places",
			},
			{
				name: `amount "1abc"`,
				body: `{"amount":"1abc","currency":"RUB","webhook_url":"https://example.com/wh"}`,
				loc:  []string{"body", "amount"},
				msg:  "Input should be a valid decimal",
				typ:  "decimal_parsing",
			},
			{
				name: `amount "NaN"`,
				body: `{"amount":"NaN","currency":"RUB","webhook_url":"https://example.com/wh"}`,
				loc:  []string{"body", "amount"},
				msg:  "Input should be a finite number",
				typ:  "finite_number",
			},
			{
				name: `amount bool`,
				body: `{"amount":true,"currency":"RUB","webhook_url":"https://example.com/wh"}`,
				loc:  []string{"body", "amount"},
				msg:  "Decimal input should be an integer, float, string or Decimal object",
				typ:  "decimal_type",
			},
			{
				name: `amount null`,
				body: `{"amount":null,"currency":"RUB","webhook_url":"https://example.com/wh"}`,
				loc:  []string{"body", "amount"},
				msg:  "Decimal input should be an integer, float, string or Decimal object",
				typ:  "decimal_type",
			},
			{
				name: `amount массив`,
				body: `{"amount":[10],"currency":"RUB","webhook_url":"https://example.com/wh"}`,
				loc:  []string{"body", "amount"},
				msg:  "Decimal input should be an integer, float, string or Decimal object",
				typ:  "decimal_type",
			},
			{
				name: `amount объект`,
				body: `{"amount":{"v":10},"currency":"RUB","webhook_url":"https://example.com/wh"}`,
				loc:  []string{"body", "amount"},
				msg:  "Decimal input should be an integer, float, string or Decimal object",
				typ:  "decimal_type",
			},
			{
				name: `currency "GBP"`,
				body: `{"amount":"10.00","currency":"GBP","webhook_url":"https://example.com/wh"}`,
				loc:  []string{"body", "currency"},
				msg:  "Input should be 'RUB', 'USD' or 'EUR'",
				typ:  "enum",
			},
			{
				name: `currency null`,
				body: `{"amount":"10.00","currency":null,"webhook_url":"https://example.com/wh"}`,
				loc:  []string{"body", "currency"},
				msg:  "Input should be 'RUB', 'USD' or 'EUR'",
				typ:  "enum",
			},
			{
				name: `webhook_url "not-a-url"`,
				body: `{"amount":"10.00","currency":"RUB","webhook_url":"not-a-url"}`,
				loc:  []string{"body", "webhook_url"},
				msg:  "Input should be a valid URL, relative URL without a base",
				typ:  "url_parsing",
			},
			{
				name: `webhook_url "ftp://example.com"`,
				body: `{"amount":"10.00","currency":"RUB","webhook_url":"ftp://example.com"}`,
				loc:  []string{"body", "webhook_url"},
				msg:  "URL scheme should be 'http' or 'https'",
				typ:  "url_scheme",
			},
			{
				name: `webhook_url null`,
				body: `{"amount":"10.00","currency":"RUB","webhook_url":null}`,
				loc:  []string{"body", "webhook_url"},
				msg:  "URL input should be a string or URL",
				typ:  "url_type",
			},
			{
				name: "description длиннее 255",
				body: `{"amount":"10.00","currency":"RUB","description":"` + strings.Repeat("a", 256) + `","webhook_url":"https://example.com/wh"}`,
				loc:  []string{"body", "description"},
				msg:  "String should have at most 255 characters",
				typ:  "string_too_long",
			},
			{
				name: `metadata массив`,
				body: `{"amount":"10.00","currency":"RUB","metadata":[1],"webhook_url":"https://example.com/wh"}`,
				loc:  []string{"body", "metadata"},
				msg:  "Input should be a valid dictionary",
				typ:  "dict_type",
			},
			{
				name: "отсутствует amount",
				body: `{"currency":"RUB","webhook_url":"https://example.com/wh"}`,
				loc:  []string{"body", "amount"},
				msg:  "Field required",
				typ:  "missing",
			},
			{
				name: "отсутствует webhook_url",
				body: `{"amount":"10.00","currency":"RUB"}`,
				loc:  []string{"body", "webhook_url"},
				msg:  "Field required",
				typ:  "missing",
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				repo := &paymentRepoFake{}
				rec := doReq(t, newTestHandler(repo, &pingerFake{}),
					http.MethodPost, "/api/v1/payments", tc.body, testAPIKey, testIDemKey)

				if rec.Code != http.StatusUnprocessableEntity {
					t.Fatalf("статус = %d, ожидаю 422, тело: %s", rec.Code, rec.Body.String())
				}
				var got struct {
					Detail []struct {
						Loc  []string `json:"loc"`
						Msg  string   `json:"msg"`
						Type string   `json:"type"`
					} `json:"detail"`
				}
				if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
					t.Fatalf("ответ не JSON: %v", err)
				}
				if len(got.Detail) != 1 {
					t.Fatalf("нарушений = %d, ожидаю 1: %s", len(got.Detail), rec.Body.String())
				}
				d := got.Detail[0]
				if !slices.Equal(d.Loc, tc.loc) {
					t.Errorf("loc = %v, ожидаю %v", d.Loc, tc.loc)
				}
				if d.Msg != tc.msg {
					t.Errorf("msg = %q, ожидаю %q", d.Msg, tc.msg)
				}
				if d.Type != tc.typ {
					t.Errorf("type = %q, ожидаю %q", d.Type, tc.typ)
				}
				if repo.created != nil {
					t.Error("хендлер вызвал сервис при 422")
				}
			})
		}
	})

	// Невалидный JSON: json_invalid с позицией декодера (F21); позиция
	// — число в loc, как у FastAPI (["body", 1]).
	t.Run("422 невалидный JSON — json_invalid с позицией", func(t *testing.T) {
		cases := []struct {
			name string
			body string
			loc  string
		}{
			{"обрывок ключа", `{oops`, `["body",1]`},
			{"обрывок значения", `{"a":`, `["body",6]`},
			{"хвост после объекта", `{} {}`, `["body",3]`},
			{"хвост после значения", `{"a":1} junk`, `["body",8]`},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				rec := doReq(t, newTestHandler(&paymentRepoFake{}, &pingerFake{}),
					http.MethodPost, "/api/v1/payments", tc.body, testAPIKey, testIDemKey)

				if rec.Code != http.StatusUnprocessableEntity {
					t.Fatalf("статус = %d, ожидаю 422, тело: %s", rec.Code, rec.Body.String())
				}
				want := `{"detail":[{"loc":` + tc.loc + `,"msg":"JSON decode error","type":"json_invalid"}]}`
				if got := jsonBody(rec); got != want {
					t.Errorf("тело = %s, ожидаю %s", got, want)
				}
			})
		}
	})

	// Не-объект и пустое тело (F21).
	t.Run("422 тело не объект или пусто", func(t *testing.T) {
		cases := []struct {
			name string
			body string
			loc  []string
			msg  string
			typ  string
		}{
			{"массив", `[1,2,3]`, []string{"body"},
				"Input should be a valid dictionary or object to extract fields from", "model_attributes_type"},
			{"скаляр", `123`, []string{"body"},
				"Input should be a valid dictionary or object to extract fields from", "model_attributes_type"},
			{"строка", `"body"`, []string{"body"},
				"Input should be a valid dictionary or object to extract fields from", "model_attributes_type"},
			{"null", `null`, []string{"body"}, "Field required", "missing"},
			{"пустое тело", ``, []string{"body"}, "Field required", "missing"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				rec := doReq(t, newTestHandler(&paymentRepoFake{}, &pingerFake{}),
					http.MethodPost, "/api/v1/payments", tc.body, testAPIKey, testIDemKey)

				if rec.Code != http.StatusUnprocessableEntity {
					t.Fatalf("статус = %d, ожидаю 422, тело: %s", rec.Code, rec.Body.String())
				}
				want := `{"detail":[{"loc":` + locJSON(tc.loc) + `,"msg":"` + tc.msg + `","type":"` + tc.typ + `"}]}`
				if got := jsonBody(rec); got != want {
					t.Errorf("тело = %s, ожидаю %s", got, want)
				}
			})
		}
	})

	// Канонический хеш fullBody вычислен независимо (SHA-256 формы
	// схемы: amount "1500.50", ключи отсортированы, без пробелов).
	const fullBodyHash = "9c1c80d82c535a204b5d5166b3b32f9e0075c1f4a905644495abcb4d9b29ae4b"

	t.Run("идемпотентный реплей того же тела — 200", func(t *testing.T) {
		hash := fullBodyHash
		existing := &domain.Payment{
			ID:          uuid.MustParse("22222222-2222-2222-2222-222222222222"),
			Amount:      "1500.50",
			Currency:    domain.CurrencyRUB,
			Status:      domain.PaymentStatusSucceeded,
			RequestHash: &hash,
			CreatedAt:   testTime,
		}
		repo := &paymentRepoFake{createErr: domain.ErrIdempotencyKeyTaken, keyPayment: existing}
		rec := doReq(t, newTestHandler(repo, &pingerFake{}),
			http.MethodPost, "/api/v1/payments", fullBody, testAPIKey, testIDemKey)

		if rec.Code != http.StatusOK {
			t.Fatalf("статус = %d, ожидаю 200, тело: %s", rec.Code, rec.Body.String())
		}
		if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
			t.Errorf("Content-Type = %q, ожидаю application/json", ct)
		}
		got := decodeAccepted(t, rec)
		if got.PaymentID != existing.ID.String() {
			t.Errorf("payment_id = %q, ожидаю существующий %q", got.PaymentID, existing.ID.String())
		}
		// Статус реплея — статус существующего платежа, не pending.
		if got.Status != "succeeded" {
			t.Errorf("status = %q, ожидаю %q из существующего платежа", got.Status, "succeeded")
		}
		if got.CreatedAt != "2026-11-15T12:30:45Z" {
			t.Errorf("created_at = %q, ожидаю %q", got.CreatedAt, "2026-11-15T12:30:45Z")
		}
	})

	t.Run("реплей с другим телом — 409", func(t *testing.T) {
		hash := fullBodyHash
		existing := &domain.Payment{
			ID:          uuid.MustParse("22222222-2222-2222-2222-222222222222"),
			RequestHash: &hash,
		}
		repo := &paymentRepoFake{createErr: domain.ErrIdempotencyKeyTaken, keyPayment: existing}
		// Тот же ключ, другое тело.
		rec := doReq(t, newTestHandler(repo, &pingerFake{}),
			http.MethodPost, "/api/v1/payments", minimalBody, testAPIKey, testIDemKey)

		if rec.Code != http.StatusConflict {
			t.Fatalf("статус = %d, ожидаю 409, тело: %s", rec.Code, rec.Body.String())
		}
		want := `{"detail":"Idempotency-Key already used with a different request body"}`
		if got := jsonBody(rec); got != want {
			t.Errorf("тело = %s, ожидаю %s", got, want)
		}
	})
}

func TestGetPayment(t *testing.T) {
	t.Run("200 полная схема", func(t *testing.T) {
		id := uuid.MustParse("33333333-3333-3333-3333-333333333333")
		desc := "order-1"
		processedAt := testTime
		repo := &paymentRepoFake{getPayment: &domain.Payment{
			ID:          id,
			Amount:      "1500.50",
			Currency:    domain.CurrencyRUB,
			Status:      domain.PaymentStatusSucceeded,
			Description: &desc,
			Metadata:    json.RawMessage(`{"sku":"A-100"}`),
			WebhookURL:  "https://example.com/wh",
			CreatedAt:   testTime,
			UpdatedAt:   testTime,
			ProcessedAt: &processedAt,
		}}
		rec := doReq(t, newTestHandler(repo, &pingerFake{}),
			http.MethodGet, "/api/v1/payments/"+id.String(), "", testAPIKey, "")

		if rec.Code != http.StatusOK {
			t.Fatalf("статус = %d, ожидаю 200, тело: %s", rec.Code, rec.Body.String())
		}
		if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
			t.Errorf("Content-Type = %q, ожидаю application/json", ct)
		}
		ts := "2026-11-15T12:30:45Z"
		want := `{"id":"33333333-3333-3333-3333-333333333333","amount":"1500.50","currency":"RUB","status":"succeeded","description":"order-1","metadata":{"sku":"A-100"},"webhook_url":"https://example.com/wh","created_at":"` + ts + `","updated_at":"` + ts + `","processed_at":"` + ts + `"}`
		if got := jsonBody(rec); got != want {
			t.Errorf("тело = %s\nожидаю %s", got, want)
		}
	})

	t.Run("200 без nullable-полей — поля присутствуют с null", func(t *testing.T) {
		id := uuid.MustParse("44444444-4444-4444-4444-444444444444")
		repo := &paymentRepoFake{getPayment: &domain.Payment{
			ID:         id,
			Amount:     "10.00",
			Currency:   domain.CurrencyUSD,
			Status:     domain.PaymentStatusPending,
			WebhookURL: "https://example.com/wh",
			CreatedAt:  testTime,
			UpdatedAt:  testTime,
		}}
		rec := doReq(t, newTestHandler(repo, &pingerFake{}),
			http.MethodGet, "/api/v1/payments/"+id.String(), "", testAPIKey, "")

		if rec.Code != http.StatusOK {
			t.Fatalf("статус = %d, ожидаю 200, тело: %s", rec.Code, rec.Body.String())
		}
		ts := "2026-11-15T12:30:45Z"
		want := `{"id":"44444444-4444-4444-4444-444444444444","amount":"10.00","currency":"USD","status":"pending","description":null,"metadata":null,"webhook_url":"https://example.com/wh","created_at":"` + ts + `","updated_at":"` + ts + `","processed_at":null}`
		if got := jsonBody(rec); got != want {
			t.Errorf("тело = %s\nожидаю %s", got, want)
		}
		if strings.HasSuffix(rec.Body.String(), "\n") {
			t.Errorf("тело %s завершается переводом строки", rec.Body.String())
		}
	})

	t.Run("404 платёж не найден", func(t *testing.T) {
		repo := &paymentRepoFake{getErr: domain.ErrPaymentNotFound}
		rec := doReq(t, newTestHandler(repo, &pingerFake{}),
			http.MethodGet, "/api/v1/payments/55555555-5555-5555-5555-555555555555", "", testAPIKey, "")

		if rec.Code != http.StatusNotFound {
			t.Fatalf("статус = %d, ожидаю 404, тело: %s", rec.Code, rec.Body.String())
		}
		if got := jsonBody(rec); got != `{"detail":"Payment not found"}` {
			t.Errorf("тело = %s, ожидаю точный detail 404", got)
		}
	})

	// Невалидный UUID в пути: текст — префикс pydantic + ошибка
	// uuid-rs (v1.23.0), как в эталоне.
	t.Run("невалидный UUID в пути — 422", func(t *testing.T) {
		cases := []struct {
			name string
			id   string
			msg  string
		}{
			{
				name: "буквы вместо hex",
				id:   "not-a-uuid",
				msg:  "Input should be a valid UUID, invalid character: found `n` at 1",
			},
			{
				name: "короткая строка",
				id:   "xyz",
				msg:  "Input should be a valid UUID, invalid character: found `x` at 1",
			},
			{
				name: "слишком короткая simple-форма",
				id:   "123",
				msg:  "Input should be a valid UUID, invalid length: expected length 32 for simple format, found 3",
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				rec := doReq(t, newTestHandler(&paymentRepoFake{}, &pingerFake{}),
					http.MethodGet, "/api/v1/payments/"+tc.id, "", testAPIKey, "")

				if rec.Code != http.StatusUnprocessableEntity {
					t.Fatalf("статус = %d, ожидаю 422, тело: %s", rec.Code, rec.Body.String())
				}
				want := `{"detail":[{"loc":["path","payment_id"],"msg":"` + tc.msg + `","type":"uuid_parsing"}]}`
				if got := jsonBody(rec); got != want {
					t.Errorf("тело = %s, ожидаю %s", got, want)
				}
			})
		}
	})
}

func TestRouterUnknownPath(t *testing.T) {
	h := newTestHandler(&paymentRepoFake{}, &pingerFake{})
	rec := doReq(t, h, http.MethodGet, "/api/v1/unknown", "", testAPIKey, "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("статус = %d, ожидаю 404 для неизвестного пути", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, ожидаю application/json", ct)
	}
	// Точное сравнение без обрезки: тело — JSON и без завершающего \n.
	if got := rec.Body.String(); got != `{"detail":"Not Found"}` {
		t.Errorf("тело = %q, ожидаю %q", got, `{"detail":"Not Found"}`)
	}
}

func TestRouterMethodNotAllowed(t *testing.T) {
	h := newTestHandler(&paymentRepoFake{}, &pingerFake{})
	for _, tc := range []struct {
		name   string
		method string
		path   string
	}{
		{"PUT на POST-маршрут", http.MethodPut, "/api/v1/payments"},
		{"DELETE на GET-маршрут id", http.MethodDelete, "/api/v1/payments/66666666-6666-6666-6666-666666666666"},
		{"POST на GET /health", http.MethodPost, "/health"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := doReq(t, h, tc.method, tc.path, "", testAPIKey, "")
			if rec.Code != http.StatusMethodNotAllowed {
				t.Fatalf("статус = %d, ожидаю 405, тело: %s", rec.Code, rec.Body.String())
			}
			if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
				t.Errorf("Content-Type = %q, ожидаю application/json", ct)
			}
			if got := rec.Body.String(); got != `{"detail":"Method Not Allowed"}` {
				t.Errorf("тело = %q, ожидаю %q", got, `{"detail":"Method Not Allowed"}`)
			}
		})
	}
}

func TestRouterTrailingSlashRedirect(t *testing.T) {
	h := newTestHandler(&paymentRepoFake{}, &pingerFake{})

	t.Run("POST /api/v1/payments/ — 307 на канонический путь", func(t *testing.T) {
		rec := doReq(t, h, http.MethodPost, "/api/v1/payments/", minimalBody, testAPIKey, testIDemKey)

		if rec.Code != http.StatusTemporaryRedirect {
			t.Fatalf("статус = %d, ожидаю 307, тело: %s", rec.Code, rec.Body.String())
		}
		if loc := rec.Header().Get("Location"); loc != "/api/v1/payments" {
			t.Errorf("Location = %q, ожидаю /api/v1/payments", loc)
		}
	})

	t.Run("307 сохраняет query и fragment", func(t *testing.T) {
		rec := doReq(t, h, http.MethodPost, "/api/v1/payments/?x=1#f", minimalBody, testAPIKey, testIDemKey)

		if rec.Code != http.StatusTemporaryRedirect {
			t.Fatalf("статус = %d, ожидаю 307, тело: %s", rec.Code, rec.Body.String())
		}
		if loc := rec.Header().Get("Location"); loc != "/api/v1/payments?x=1#f" {
			t.Errorf("Location = %q, ожидаю /api/v1/payments?x=1#f", loc)
		}
	})

	t.Run("GET /api/v1/payments/ — 404 (GET-маршрута на канонический путь нет)", func(t *testing.T) {
		rec := doReq(t, h, http.MethodGet, "/api/v1/payments/", "", testAPIKey, "")

		if rec.Code != http.StatusNotFound {
			t.Fatalf("статус = %d, ожидаю 404, тело: %s", rec.Code, rec.Body.String())
		}
		if got := rec.Body.String(); got != `{"detail":"Not Found"}` {
			t.Errorf("тело = %q, ожидаю %q", got, `{"detail":"Not Found"}`)
		}
	})

	t.Run("trailing slash на GET id — 307 на путь без «/»", func(t *testing.T) {
		rec := doReq(t, h, http.MethodGet, "/api/v1/payments/66666666-6666-6666-6666-666666666666/", "", testAPIKey, "")

		if rec.Code != http.StatusTemporaryRedirect {
			t.Fatalf("статус = %d, ожидаю 307, тело: %s", rec.Code, rec.Body.String())
		}
		if loc := rec.Header().Get("Location"); loc != "/api/v1/payments/66666666-6666-6666-6666-666666666666" {
			t.Errorf("Location = %q, ожидаю путь без завершающего «/»", loc)
		}
	})
}
