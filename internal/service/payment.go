// Package service — бизнес-логика процессинга платежей: создание
// платежей с идемпотентностью (POST /api/v1/payments), обработка
// сообщений очереди payments.new (эмуляция платёжного шлюза, см.
// ProcessingService) и диспетчер доставки вебхуков (WebhookDispatcher).
//
// Слой зависит только от интерфейсов internal/repository и типов
// internal/domain: конкретная реализация хранилища (internal/postgres)
// подключается на уровне main-команд. Все методы принимают
// context.Context и распространяют его на операции хранилища и
// HTTP-клиента.
package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"

	"payment-processing/internal/domain"
	"payment-processing/internal/repository"
)

// TopicPaymentNew — тема outbox / очередь RabbitMQ для новых платежей:
// consumer завершает платёж и создаёт запись доставки вебхука.
const TopicPaymentNew = "payments.new"

// maxDescriptionLength — ограничение на длину description (255 символов,
// как в эталоне).
const maxDescriptionLength = 255

// Тексты и типы нарушений 422 — точные строки pydantic
// (pydantic-core 2.46.4, сверено с эталоном); фиксированный формат
// ответа — loc/msg/type (расширенные ключи input/ctx не добавляются).
const (
	msgFieldRequired    = "Field required"
	msgGreaterZero      = "Input should be greater than 0"
	msgLessMaxAmount    = "Input should be less than or equal to 99999999.99"
	msgDecimalMaxPlaces = "Decimal input should have no more than 2 decimal places"
	msgDecimalParsing   = "Input should be a valid decimal"
	msgDecimalType      = "Decimal input should be an integer, float, string or Decimal object"
	msgFiniteNumber     = "Input should be a finite number"
	msgCurrencyEnum     = "Input should be 'RUB', 'USD' or 'EUR'"
	msgStringTooLong    = "String should have at most 255 characters"
	msgStringType       = "Input should be a valid string"
	msgDictType         = "Input should be a valid dictionary"
	// MsgModelAttributes — нарушение на уровне всего тела (массив/скаляр,
	// иной Content-Type); доступно для handler (422 до разбора тела).
	MsgModelAttributes = "Input should be a valid dictionary or object to extract fields from"
	msgJSONDecode      = "JSON decode error"
	msgURLScheme       = "URL scheme should be 'http' or 'https'"
	msgURLType         = "URL input should be a string or URL"
	// MsgUUIDParsingPrefix — префикс текста uuid_parsing; хвост зависит от
	// значения и формируется в handler (parseUUID).
	MsgUUIDParsingPrefix = "Input should be a valid UUID, "

	typeMissing          = "missing"
	typeGreaterThan      = "greater_than"
	typeLessThanEqual    = "less_than_equal"
	typeDecimalMaxPlaces = "decimal_max_places"
	typeDecimalParsing   = "decimal_parsing"
	typeDecimalType      = "decimal_type"
	typeFiniteNumber     = "finite_number"
	typeEnum             = "enum"
	typeStringTooLong    = "string_too_long"
	typeStringType       = "string_type"
	typeDictType         = "dict_type"
	TypeModelAttributes  = "model_attributes_type"
	typeJSONInvalid      = "json_invalid"
	typeURLParsing       = "url_parsing"
	typeURLScheme        = "url_scheme"
	typeURLType          = "url_type"
	// TypeUUIDParsing — тип нарушения uuid в пути (см. MsgUUIDParsingPrefix).
	TypeUUIDParsing = "uuid_parsing"
)

// Ошибки ветки идемпотентности; handler возвращает из них 409
// (detail — точный текст из спецификации, см. handler.writeCreateError).
var (
	// ErrIdempotencyKeyUsed — Idempotency-Key уже использован с другим
	// телом запроса. Текст совпадает с detail ответа 409 из
	// спецификации; Idempotency-Key — имя заголовка.
	ErrIdempotencyKeyUsed = errors.New("Idempotency-Key already used with a different request body")

	// ErrPaymentConflict — Idempotency-Key занят, но соответствующая
	// запись платежа не найдена. Текст ошибки служебный и в ответ не
	// попадает: handler пишет detail из спецификации.
	ErrPaymentConflict = errors.New("payment conflict")
)

// FieldError — одно нарушение валидации (структура как у FastAPI:
// loc/msg/type); handler собирает из набора ошибок ответ 422.
type FieldError struct {
	Loc  []string
	Msg  string
	Type string
}

// ValidationError — тело запроса или заголовок не прошли валидацию;
// handler возвращает 422.
type ValidationError struct {
	Errors []FieldError
}

// Error перечисляет все нарушения в одной строке.
func (e *ValidationError) Error() string {
	msgs := make([]string, 0, len(e.Errors))
	for _, fe := range e.Errors {
		msgs = append(msgs, fmt.Sprintf("%s: %s", strings.Join(fe.Loc, "."), fe.Msg))
	}
	return strings.Join(msgs, "; ")
}

// CreatePaymentResult — исход CreatePayment: созданный или существующий
// платёж и флаг идемпотентного реплея (handler отвечает 200 для
// реплея и 202 для нового платежа).
type CreatePaymentResult struct {
	Payment  *domain.Payment
	Replayed bool
}

// PaymentService — создание и чтение платежей (POST/GET /api/v1/payments).
type PaymentService struct {
	repo repository.PaymentRepository
}

// NewPaymentService возвращает PaymentService.
func NewPaymentService(repo repository.PaymentRepository) *PaymentService {
	return &PaymentService{repo: repo}
}

// CreatePayment создаёт платёж (спецификация §4): валидация тела и
// Idempotency-Key, request_hash, uuid4 и атомарная запись payment +
// outbox в одной транзакции. При конфликте по уникальному ключу
// выполняется ветка идемпотентности:
//
//   - запись не найдена — ErrPaymentConflict (409 "Payment conflict");
//   - request_hash существующего платежа не NULL и не совпал —
//     ErrIdempotencyKeyUsed (409 "Idempotency-Key already used with a
//     different request body");
//   - request_hash NULL (запись до введения проверки тела) или совпал —
//     реплей существующего платежа: Replayed=true (200).
//
// *ValidationError — 422 (валидация тела/заголовка). Ошибки хранилища
// пробрасываются обёрнутыми (handler — 500).
func (s *PaymentService) CreatePayment(ctx context.Context, body []byte, idempotencyKey string) (*CreatePaymentResult, error) {
	vars, err := validatePaymentRequest(body, idempotencyKey)
	if err != nil {
		return nil, err
	}
	requestHash := RequestHash(vars)

	payment := &domain.Payment{
		ID:             uuid.New(),
		Amount:         vars.amount,
		Currency:       vars.currency,
		Status:         domain.PaymentStatusPending,
		Description:    vars.description,
		Metadata:       vars.metadata,
		IdempotencyKey: idempotencyKey,
		RequestHash:    &requestHash,
		WebhookURL:     vars.webhookURL,
	}
	outbox := &domain.Outbox{
		ID:      uuid.New(),
		Topic:   TopicPaymentNew,
		Payload: outboxPayload(payment.ID),
	}

	err = s.repo.CreateWithOutbox(ctx, payment, outbox)
	if errors.Is(err, domain.ErrIdempotencyKeyTaken) {
		return s.idempotentReplay(ctx, idempotencyKey, requestHash)
	}
	if err != nil {
		return nil, fmt.Errorf("create payment: %w", err)
	}
	return &CreatePaymentResult{Payment: payment}, nil
}

// idempotentReplay — ветка идемпотентности при конфликте unique:
// читает существующий платёж по ключу и решает, реплей это
// (Replayed=true) или конфликт (ErrPaymentConflict /
// ErrIdempotencyKeyUsed).
func (s *PaymentService) idempotentReplay(ctx context.Context, idempotencyKey, requestHash string) (*CreatePaymentResult, error) {
	existing, err := s.repo.GetByIdempotencyKey(ctx, idempotencyKey)
	if errors.Is(err, domain.ErrPaymentNotFound) {
		// Ключ занят, но записи нет — расхождение состояния (например,
		// откат конкурентной транзакции); эталон возвращает 409.
		return nil, ErrPaymentConflict
	}
	if err != nil {
		return nil, fmt.Errorf("create payment: get by idempotency key: %w", err)
	}
	// request_hash NULL — запись до введения проверки тела: не сверяем
	// (backward compatibility, как в эталоне).
	if existing.RequestHash != nil && *existing.RequestHash != requestHash {
		return nil, ErrIdempotencyKeyUsed
	}
	return &CreatePaymentResult{Payment: existing, Replayed: true}, nil
}

// GetPayment читает платёж по ID без блокировки. domain.ErrPaymentNotFound
// пробрасывается вызывающему (handler возвращает 404).
func (s *PaymentService) GetPayment(ctx context.Context, id uuid.UUID) (*domain.Payment, error) {
	p, err := s.repo.GetByID(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("get payment: %w", err)
	}
	return p, nil
}

// outboxPayload — payload сообщения outbox: {"payment_id": "<uuid>"}.
func outboxPayload(id uuid.UUID) []byte {
	// Маршалинг map[string]string не может завершиться ошибкой.
	b, _ := json.Marshal(map[string]string{"payment_id": id.String()})
	return b
}

// paymentVars — результат валидации тела POST /api/v1/payments.
type paymentVars struct {
	amount      string // каноническая форма: два знака после точки
	currency    domain.Currency
	description *string
	metadata    json.RawMessage // nil, если поле не передано
	webhookURL  string
}

// bodyError — нарушение на уровне всего тела (loc ["body"] или
// ["body", <позиция> для json_invalid); в отличие от нарушений полей
// не смешивается с остальными (эталон при невалидном JSON возвращает
// только его).
type bodyError struct {
	fieldError FieldError
}

func (e *bodyError) Error() string { return e.fieldError.Msg }

// newBodyError собирает нарушение уровня тела.
func newBodyError(loc []string, msg, typ string) error {
	return &bodyError{fieldError: FieldError{Loc: loc, Msg: msg, Type: typ}}
}

// bodyMissing — пустое тело или null: эталон отвечает «объект не
// передан» (Field required по всему телу).
func bodyMissing() error {
	return newBodyError([]string{"body"}, msgFieldRequired, typeMissing)
}

// bodyNotObject — тело не JSON-объект (массив, скаляр, либо
// непустой текст при ином Content-Type): нарушение на loc ["body"].
func bodyNotObject() error {
	return newBodyError([]string{"body"}, MsgModelAttributes, TypeModelAttributes)
}

// bodyJSONInvalid — невалидный JSON; loc несёт позицию ошибки декодера
// (как pos в json.loads эталона).
func bodyJSONInvalid(offset int) error {
	return newBodyError([]string{"body", strconv.Itoa(offset)}, msgJSONDecode, typeJSONInvalid)
}

// decodeBody разбирает тело запроса в map (числа — json.Number, чтобы
// канонизация amount сохранила литеральный текст). Возвращает map для
// JSON-объекта и *bodyError для остальных случаев: пустое тело / null —
// bodyMissing, не-объект — bodyNotObject, невалидный JSON (включая
// хвост после значения) — bodyJSONInvalid с позицией.
func decodeBody(body []byte) (map[string]any, error) {
	if len(body) == 0 {
		return nil, bodyMissing()
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var raw any
	if err := dec.Decode(&raw); err != nil {
		switch {
		case errors.Is(err, io.ErrUnexpectedEOF):
			// Обрывок тела: json.loads указывает позицию после
			// последнего символа (char = len+1).
			return nil, bodyJSONInvalid(len(body) + 1)
		default:
			var syn *json.SyntaxError
			if errors.As(err, &syn) {
				// json.loads отсчитывает pos с нуля, Go Offset — с 1.
				return nil, bodyJSONInvalid(int(syn.Offset) - 1)
			}
			return nil, bodyNotObject()
		}
	}
	// Хвост после значения (json.loads: "Extra data") — тоже
	// json_invalid; позиция — первый непустой байт после значения.
	for i := int(dec.InputOffset()); i < len(body); i++ {
		switch body[i] {
		case ' ', '\t', '\n', '\r':
		default:
			return nil, bodyJSONInvalid(i)
		}
	}
	switch v := raw.(type) {
	case map[string]any:
		return v, nil
	case nil:
		return nil, bodyMissing()
	default:
		return nil, bodyNotObject()
	}
}

// validatePaymentRequest валидирует тело запроса и Idempotency-Key
// (спецификация §4): amount — JSON-число или строка (эталон pydantic
// Decimal), > 0, не более двух знаков после точки, <= 99999999.99;
// currency — RUB/USD/EUR; description — строка до 255 символов;
// metadata — JSON-объект; webhook_url — валидный http(s)-URL. Все
// нарушения собираются в одну *ValidationError (422), как в эталоне;
// порядок — заголовок, затем поля схемы.
func validatePaymentRequest(body []byte, idempotencyKey string) (*paymentVars, error) {
	var fields []FieldError

	if idempotencyKey == "" {
		fields = append(fields, FieldError{
			Loc:  []string{"header", "Idempotency-Key"},
			Msg:  msgFieldRequired,
			Type: typeMissing,
		})
	}

	m, err := decodeBody(body)
	if err != nil {
		var be *bodyError
		if errors.As(err, &be) {
			// Валидация тела не выполняется: возвращаем только
			// нарушение уровня тела (эталон при невалидном JSON не
			// смешивает его с ошибками заголовков).
			return nil, &ValidationError{Errors: []FieldError{be.fieldError}}
		}
		return nil, err
	}

	var v paymentVars
	addBody := func(field, msg, typ string) {
		fields = append(fields, FieldError{Loc: []string{"body", field}, Msg: msg, Type: typ})
	}

	// amount: обязательное JSON-число или строка (эталон pydantic
	// Decimal); null/bool/массив/объект — нарушение типа.
	if raw, present := m["amount"]; present {
		switch t := raw.(type) {
		case string:
			if canon, aerr := domain.ValidateAmount(t); aerr == nil {
				v.amount = canon
			} else {
				fields = append(fields, amountFieldError(aerr))
			}
		case json.Number:
			text, ferr := canonicalFloatText(t.String())
			if ferr != nil {
				fields = append(fields, FieldError{
					Loc:  []string{"body", "amount"},
					Msg:  msgFiniteNumber,
					Type: typeFiniteNumber,
				})
			} else if canon, aerr := domain.ValidateAmount(text); aerr == nil {
				v.amount = canon
			} else {
				fields = append(fields, amountFieldError(aerr))
			}
		default:
			addBody("amount", msgDecimalType, typeDecimalType)
		}
	} else {
		addBody("amount", msgFieldRequired, typeMissing)
	}

	// currency: обязательное JSON-значение-строка, RUB/USD/EUR;
	// null и прочие типы — нарушение enum (не «отсутствует»).
	if raw, present := m["currency"]; present {
		if cs, ok := raw.(string); ok && domain.Currency(cs).Valid() {
			v.currency = domain.Currency(cs)
		} else {
			addBody("currency", msgCurrencyEnum, typeEnum)
		}
	} else {
		addBody("currency", msgFieldRequired, typeMissing)
	}

	// description: опциональная строка, до 255 символов (null — как
	// отсутствие поля).
	if raw, present := m["description"]; present {
		switch t := raw.(type) {
		case string:
			if utf8.RuneCountInString(t) > maxDescriptionLength {
				addBody("description", msgStringTooLong, typeStringTooLong)
			} else {
				v.description = &t
			}
		case nil:
		default:
			addBody("description", msgStringType, typeStringType)
		}
	}

	// metadata: опциональный JSON-объект (null — как отсутствие поля).
	if raw, present := m["metadata"]; present {
		switch t := raw.(type) {
		case map[string]any:
			// Объект пришёл из json.Unmarshal, маршалинг не может упасть.
			v.metadata, _ = json.Marshal(t)
		case nil:
		default:
			addBody("metadata", msgDictType, typeDictType)
		}
	}

	// webhook_url: обязательный валидный http(s)-URL; null и прочие
	// типы — нарушение url_type (в отличие от description/metadata,
	// поле не Optional, и null эталон валидирует как значение).
	if raw, present := m["webhook_url"]; present {
		switch us := raw.(type) {
		case string:
			// Хранится нормализованный URL (пустой path → "/"), как
			// str(HttpUrl) в эталоне.
			if normalized, msg, typ, ok := validateWebhookURL(us); ok {
				v.webhookURL = normalized
			} else {
				addBody("webhook_url", msg, typ)
			}
		default:
			addBody("webhook_url", msgURLType, typeURLType)
		}
	} else {
		addBody("webhook_url", msgFieldRequired, typeMissing)
	}

	if len(fields) > 0 {
		return nil, &ValidationError{Errors: fields}
	}
	return &v, nil
}

// amountFieldError — маппинг класса ошибки amount на нарушение pydantic.
func amountFieldError(aerr error) FieldError {
	ae := &domain.AmountError{}
	if !errors.As(aerr, &ae) {
		return FieldError{Loc: []string{"body", "amount"}, Msg: msgDecimalParsing, Type: typeDecimalParsing}
	}
	switch ae.Kind {
	case domain.AmountErrorNotFinite:
		return FieldError{Loc: []string{"body", "amount"}, Msg: msgFiniteNumber, Type: typeFiniteNumber}
	case domain.AmountErrorNotPositive:
		return FieldError{Loc: []string{"body", "amount"}, Msg: msgGreaterZero, Type: typeGreaterThan}
	case domain.AmountErrorTooLarge:
		return FieldError{Loc: []string{"body", "amount"}, Msg: msgLessMaxAmount, Type: typeLessThanEqual}
	case domain.AmountErrorTooManyDigits:
		return FieldError{Loc: []string{"body", "amount"}, Msg: msgDecimalMaxPlaces, Type: typeDecimalMaxPlaces}
	default:
		return FieldError{Loc: []string{"body", "amount"}, Msg: msgDecimalParsing, Type: typeDecimalParsing}
	}
}

// canonicalFloatText — литерал JSON-числа в кратчайшее десятичное
// представление float64: эталон сначала превращает JSON-число в float
// (json.loads), а уже его — в Decimal, поэтому "1.00000000000000000001"
// у него читается как 1.0.
func canonicalFloatText(lit string) (string, error) {
	f, err := strconv.ParseFloat(lit, 64)
	if err != nil {
		return "", err
	}
	return strconv.FormatFloat(f, 'g', -1, 64), nil
}

// validateWebhookURL — валидация webhook_url как pydantic HttpUrl:
// http/https-URL с хостом и валидным портом. При успехе возвращает
// каноническую форму (canonicalWebhookURL: строчный хост, дефолтный
// порт опущен, пустой path → "/") — поведение str(HttpUrl) эталона,
// при отказе — msg/type нарушения (pydantic).
func validateWebhookURL(s string) (normalized, msg, typ string, ok bool) {
	u, err := url.Parse(s)
	if err != nil {
		return "", "Input should be a valid URL, " + urlParseErrorSuffix(err), typeURLParsing, false
	}
	switch u.Scheme {
	case "":
		return "", "Input should be a valid URL, relative URL without a base", typeURLParsing, false
	case "http", "https":
	default:
		return "", msgURLScheme, typeURLScheme, false
	}
	if u.Host == "" {
		return "", "Input should be a valid URL, empty host", typeURLParsing, false
	}
	// Go не проверяет диапазон порта при разборе; эталон (url crate)
	// отклоняет > 65535.
	if port := u.Port(); port != "" {
		if p, perr := strconv.Atoi(port); perr == nil && p > 65535 {
			return "", "Input should be a valid URL, invalid port number", typeURLParsing, false
		}
	}
	// Каноническая форма совпадает со входом хеша идемпотентности
	// (RequestHash строит хеш от canonicalWebhookURL).
	return canonicalWebhookURL(s), "", "", true
}

// urlParseErrorSuffix — текст ошибки разбора URL в формулировке
// эталона (url crate) по классу ошибки Go.
func urlParseErrorSuffix(err error) string {
	msg := err.Error()
	switch {
	case strings.Contains(msg, "invalid port"):
		return "invalid port number"
	case strings.Contains(msg, "in host name"),
		strings.Contains(msg, "missing ']' in host"),
		strings.Contains(msg, "invalid control character"):
		return "invalid international domain name"
	case strings.Contains(msg, "invalid URL escape"):
		return "invalid percent-encoding"
	case strings.Contains(msg, "missing protocol scheme"):
		return "relative URL without a base"
	default:
		return "URL input was not valid"
	}
}
