package handler

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	"payment-processing/internal/domain"
	"payment-processing/internal/service"
)

// maxRequestBodyBytes — предел размера тела POST /api/v1/payments
// (1 МиБ): защита от неограниченного чтения тела. В эталоне явного
// лимита нет, превышение здесь отвечает 413.
const maxRequestBodyBytes = 1 << 20

// utcTime — временная метка, сериализуемая как метка pydantic
// (model_dump_json): UTC, суффикс Z; дробная часть — ровно 6 знаков
// микросекунд при µs != 0 ("2026-11-26T15:19:39.817240Z"), отсутствует
// при µs == 0 ("2026-11-26T15:19:39Z").
type utcTime time.Time

// MarshalJSON форматирует метку в UTC; value-receiver, чтобы тип
// работал и для полей-значений, и для полей-указателей.
func (t utcTime) MarshalJSON() ([]byte, error) {
	u := time.Time(t).UTC()
	s := u.Format("2006-01-02T15:04:05")
	if us := u.Nanosecond() / 1000; us != 0 {
		s += fmt.Sprintf(".%06d", us)
	}
	return json.Marshal(s + "Z")
}

// paymentAccepted — ответ POST /api/v1/payments (202 новый / 200
// идемпотентный реплей).
type paymentAccepted struct {
	PaymentID string               `json:"payment_id"`
	Status    domain.PaymentStatus `json:"status"`
	CreatedAt utcTime              `json:"created_at"`
}

// paymentResponse — ответ GET /api/v1/payments/{id}. Nullable-поля
// (description, metadata, processed_at) присутствуют в ответе с null
// (без omitempty — паритет с эталоном).
type paymentResponse struct {
	ID          uuid.UUID            `json:"id"`
	Amount      string               `json:"amount"`
	Currency    domain.Currency      `json:"currency"`
	Status      domain.PaymentStatus `json:"status"`
	Description *string              `json:"description"`
	Metadata    json.RawMessage      `json:"metadata"`
	WebhookURL  string               `json:"webhook_url"`
	CreatedAt   utcTime              `json:"created_at"`
	UpdatedAt   utcTime              `json:"updated_at"`
	ProcessedAt *utcTime             `json:"processed_at"`
}

// createPayment — POST /api/v1/payments (спецификация §4): Content-Type
// по семантике FastAPI (application/json с любыми параметрами или
// отсутствие заголовка — тело парсится как JSON; иной тип — 422
// model_attributes_type), валидация тела и Idempotency-Key, request_hash
// и запись payment + outbox в сервисе; 202 — новый платёж, 200 —
// идемпотентный реплей, 409 — конфликт ключа, 422 — валидация.
func (a *api) createPayment(w http.ResponseWriter, r *http.Request) {
	if !jsonContentType(r.Header.Get("Content-Type")) {
		// Иной Content-Type: FastAPI передаёт тело как есть, и оно не
		// может быть объектом схемы.
		writeValidationError(w, &service.ValidationError{Errors: []service.FieldError{
			{Loc: []string{"body"}, Msg: service.MsgModelAttributes, Type: service.TypeModelAttributes},
		}})
		return
	}

	body, ok := readRequestBody(w, r)
	if !ok {
		return
	}

	res, err := a.payments.CreatePayment(r.Context(), body, r.Header.Get("Idempotency-Key"))
	if err != nil {
		a.writeCreateError(w, err)
		return
	}

	status := http.StatusAccepted
	if res.Replayed {
		status = http.StatusOK
	}
	writeJSON(w, status, paymentAccepted{
		PaymentID: res.Payment.ID.String(),
		Status:    res.Payment.Status,
		CreatedAt: utcTime(res.Payment.CreatedAt),
	})
}

// getPayment — GET /api/v1/payments/{id} (спецификация §4): 200 —
// полный объект платежа (nullable-поля при null — null в ответе),
// 404 {"detail": "Payment not found"}, невалидный UUID в пути — 422.
func (a *api) getPayment(w http.ResponseWriter, r *http.Request) {
	id, uuidErr := parseUUID(r.PathValue("id"))
	if uuidErr != "" {
		writeValidationError(w, &service.ValidationError{Errors: []service.FieldError{
			{Loc: []string{"path", "payment_id"}, Msg: service.MsgUUIDParsingPrefix + uuidErr, Type: service.TypeUUIDParsing},
		}})
		return
	}

	p, err := a.payments.GetPayment(r.Context(), id)
	if err != nil {
		if errors.Is(err, domain.ErrPaymentNotFound) {
			writeDetail(w, http.StatusNotFound, "Payment not found")
			return
		}
		a.log.Error("get payment failed", "payment_id", id.String(), "error", err)
		writeDetail(w, http.StatusInternalServerError, "Internal server error")
		return
	}

	var processedAt *utcTime
	if p.ProcessedAt != nil {
		t := utcTime(*p.ProcessedAt)
		processedAt = &t
	}
	writeJSON(w, http.StatusOK, paymentResponse{
		ID:          p.ID,
		Amount:      p.Amount,
		Currency:    p.Currency,
		Status:      p.Status,
		Description: p.Description,
		Metadata:    p.Metadata,
		WebhookURL:  p.WebhookURL,
		CreatedAt:   utcTime(p.CreatedAt),
		UpdatedAt:   utcTime(p.UpdatedAt),
		ProcessedAt: processedAt,
	})
}

// jsonContentType — семантика FastAPI для тела: без Content-Type
// (заголовок отсутствует или пустой) и для application/json с любыми
// параметрами (регистр-независимо, включая */+json) тело парсится как
// JSON; прочие типы — false, и хендлер отвечает 422
// model_attributes_type (FastAPI передаёт такое тело как есть, а оно не
// может быть объектом схемы).
func jsonContentType(ct string) bool {
	if ct == "" {
		return true
	}
	// FastAPI (email.message) берёт тип до первой «;» и не валидирует
	// параметры (включая битые, «application/json; charset»), делаем
	// то же; mime.ParseMediaType на них падает.
	mediaType := ct
	if i := strings.IndexByte(ct, ';'); i >= 0 {
		mediaType = ct[:i]
	}
	mediaType = strings.ToLower(strings.TrimSpace(mediaType))
	return mediaType == "application/json" || strings.HasSuffix(mediaType, "+json")
}

// parseUUID — разбор UUID в пути GET как в эталоне (алгоритм uuid-rs:
// simple 32 hex, hyphenated 8-4-4-4-12, braced {...}, urn:uuid:...) с
// точными текстами ошибок pydantic (uuid_parsing). Возвращает пустую
// строку при успехе и сообщение об ошибке (без префикса
// "Input should be a valid UUID, ") при отказе.
func parseUUID(s string) (uuid.UUID, string) {
	// Попытка разбора: только канонические формы эталона —
	// simple (32 hex), hyphenated (36), braced (38), urn (45).
	var inner string
	switch {
	case len(s) == 32:
		inner = s
	case len(s) == 36:
		inner = s
	case len(s) == 38 && s[0] == '{' && s[37] == '}':
		inner = s[1:37]
	case len(s) == 45 && strings.HasPrefix(s, "urn:uuid:"):
		inner = s[9:45]
	default:
		return uuid.Nil, uuidParseError(s)
	}
	if u, ok := parseUUIDInner(inner); ok {
		return u, ""
	}
	return uuid.Nil, uuidParseError(s)
}

// parseUUIDInner — проверяет раскладку внутреннего ряда (simple — 32
// hex-символа; hyphenated — дефисы ровно на позициях 8/13/18/23) и
// возвращает разобранный UUID. ok=false, если раскладка не сходится.
func parseUUIDInner(inner string) (uuid.UUID, bool) {
	if strings.ContainsAny(inner, "-") {
		for _, pos := range []int{8, 13, 18, 23} {
			if inner[pos] != '-' {
				return uuid.Nil, false
			}
		}
	}
	hex := strings.ReplaceAll(inner, "-", "")
	if len(hex) != 32 {
		return uuid.Nil, false
	}
	for i := 0; i < len(hex); i++ {
		if !isHexDigit(hex[i]) {
			return uuid.Nil, false
		}
	}
	u, err := uuid.Parse(hex[:8] + "-" + hex[8:12] + "-" + hex[12:16] + "-" + hex[16:20] + "-" + hex[20:])
	if err != nil {
		return uuid.Nil, false
	}
	return u, true
}

// uuidParseError — классификация ошибки разбора UUID по алгоритму
// uuid-rs (into_err): позиция в сообщении — 1-байтовый индекс в
// исходной строке.
func uuidParseError(s string) string {
	inner := s
	offset := 0
	simple := true
	if len(s) >= 2 && s[0] == '{' && s[len(s)-1] == '}' {
		inner = s[1 : len(s)-1]
		offset = 1
		simple = false
	} else if strings.HasPrefix(s, "urn:uuid:") {
		inner = s[9:]
		offset = 9
		simple = false
	}

	hyphens := 0
	groupBounds := [4]int{}
	for i, r := range inner {
		switch {
		case r > 0x7f:
			return fmt.Sprintf("invalid character: found `%c` at %d", r, i+offset+1)
		case r == '-':
			if hyphens < 4 {
				groupBounds[hyphens] = i
			}
			hyphens++
		case isHexDigit(byte(r)):
		default:
			return fmt.Sprintf("invalid character: found `%c` at %d", r, i+offset+1)
		}
	}
	if hyphens == 0 && simple {
		return fmt.Sprintf("invalid length: expected length 32 for simple format, found %d", len(s))
	}
	if hyphens != 4 {
		return fmt.Sprintf("invalid group count: expected 5, found %d", hyphens+1)
	}
	blockStarts := [5]int{0, 9, 14, 19, 24}
	expected := [5]int{8, 4, 4, 4, 12}
	for i := 0; i < 4; i++ {
		if groupBounds[i] != blockStarts[i+1]-1 {
			return fmt.Sprintf("invalid group length in group %d: expected %d, found %d",
				i, expected[i], groupBounds[i]-blockStarts[i])
		}
	}
	return fmt.Sprintf("invalid group length in group 4: expected 12, found %d", len(s)-blockStarts[4])
}

func isHexDigit(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

// readRequestBody читает тело запроса с лимитом maxRequestBodyBytes.
// При превышении лимита пишет 413 и возвращает ok=false; при ином
// сбое чтения — 500.
func readRequestBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
	body, err := io.ReadAll(r.Body)
	if err == nil {
		return body, true
	}
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		writeDetail(w, http.StatusRequestEntityTooLarge, "Request body too large")
		return nil, false
	}
	writeDetail(w, http.StatusInternalServerError, "Internal server error")
	return nil, false
}

// writeCreateError маппит ошибку CreatePayment на HTTP-ответ
// (спецификация §4): *ValidationError — 422 с массивом нарушений;
// ErrIdempotencyKeyUsed/ErrPaymentConflict — 409, detail — точный
// текст из спецификации; прочее — 500.
func (a *api) writeCreateError(w http.ResponseWriter, err error) {
	var ve *service.ValidationError
	if errors.As(err, &ve) {
		writeValidationError(w, ve)
		return
	}
	// Детали 409 — литералы из спецификации (docs/specs/go-port),
	// а не текст служебных ошибок: текст ошибок служит коду, а текст
	// ответа — контракт API.
	switch {
	case errors.Is(err, service.ErrIdempotencyKeyUsed):
		writeDetail(w, http.StatusConflict, "Idempotency-Key already used with a different request body")
	case errors.Is(err, service.ErrPaymentConflict):
		writeDetail(w, http.StatusConflict, "Payment conflict")
	default:
		a.log.Error("create payment failed", "error", err)
		writeDetail(w, http.StatusInternalServerError, "Internal server error")
	}
}
