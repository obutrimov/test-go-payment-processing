package service

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/google/uuid"

	"payment-processing/internal/domain"
)

// completeCall — один вызов CompleteIfPending в fake-хранилище.
type completeCall struct {
	id     uuid.UUID
	status domain.PaymentStatus
}

// paymentRepoFake — fake-реализация repository.PaymentRepository.
type paymentRepoFake struct {
	mu        sync.Mutex
	created   *domain.Payment
	outbox    *domain.Outbox
	createErr error

	getPayment *domain.Payment
	getErr     error

	keyPayment *domain.Payment
	keyErr     error

	completeErr   error
	completeCalls []completeCall
}

func (f *paymentRepoFake) CreateWithOutbox(_ context.Context, p *domain.Payment, o *domain.Outbox) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.createErr != nil {
		return f.createErr
	}
	f.created, f.outbox = p, o
	return nil
}

func (f *paymentRepoFake) GetByID(_ context.Context, _ uuid.UUID) (*domain.Payment, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.getErr != nil {
		return nil, f.getErr
	}
	return f.getPayment, nil
}

func (f *paymentRepoFake) GetByIdempotencyKey(_ context.Context, _ string) (*domain.Payment, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.keyErr != nil {
		return nil, f.keyErr
	}
	return f.keyPayment, nil
}

func (f *paymentRepoFake) CompleteIfPending(_ context.Context, id uuid.UUID, status domain.PaymentStatus) (*domain.Payment, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.completeCalls = append(f.completeCalls, completeCall{id: id, status: status})
	if f.completeErr != nil {
		return nil, f.completeErr
	}
	return f.getPayment, nil
}

var validPaymentBody = []byte(`{"amount":"1500.5","currency":"RUB","description":"order-1","metadata":{"sku":"A-100"},"webhook_url":"https://example.com/wh"}`)

// existingPayment — существующий платёж для ветки идемпотентности.
func existingPayment(hash *string) *domain.Payment {
	desc := "order-1"
	return &domain.Payment{
		ID:             uuid.MustParse("11111111-1111-1111-1111-111111111111"),
		Amount:         "1500.50",
		Currency:       domain.CurrencyRUB,
		Status:         domain.PaymentStatusSucceeded,
		Description:    &desc,
		Metadata:       json.RawMessage(`{"sku":"A-100"}`),
		IdempotencyKey: "key-1",
		RequestHash:    hash,
		WebhookURL:     "https://example.com/wh",
	}
}

func TestCreatePayment(t *testing.T) {
	ctx := context.Background()

	t.Run("успешное создание — новый платёж и запись outbox", func(t *testing.T) {
		repo := &paymentRepoFake{}
		svc := NewPaymentService(repo)

		res, err := svc.CreatePayment(ctx, validPaymentBody, "key-1")
		if err != nil {
			t.Fatalf("CreatePayment вернул ошибку: %v", err)
		}
		if res.Replayed {
			t.Fatal("Replayed = true при создании нового платежа")
		}
		p := res.Payment
		if p.ID == uuid.Nil {
			t.Fatal("ID нового платежа пустой")
		}
		if p.Amount != "1500.50" {
			t.Errorf("Amount = %q, ожидаю каноническую форму %q", p.Amount, "1500.50")
		}
		if p.Currency != domain.CurrencyRUB {
			t.Errorf("Currency = %s", p.Currency)
		}
		if p.Status != domain.PaymentStatusPending {
			t.Errorf("Status = %s, ожидаю PENDING", p.Status)
		}
		if p.IdempotencyKey != "key-1" {
			t.Errorf("IdempotencyKey = %q", p.IdempotencyKey)
		}
		if p.WebhookURL != "https://example.com/wh" {
			t.Errorf("WebhookURL = %q", p.WebhookURL)
		}
		if p.Description == nil || *p.Description != "order-1" {
			t.Errorf("Description = %v, ожидаю %q", p.Description, "order-1")
		}
		if string(p.Metadata) != `{"sku":"A-100"}` {
			t.Errorf("Metadata = %s", p.Metadata)
		}
		wantHash := hashValidBody(t, string(validPaymentBody))
		if p.RequestHash == nil || *p.RequestHash != wantHash {
			t.Errorf("RequestHash = %v, ожидаю %s", p.RequestHash, wantHash)
		}

		// Outbox записан вместе с платёжом: тема payments.new,
		// payload — {"payment_id": "<uuid>"}.
		o := repo.outbox
		if o == nil || repo.created != p {
			t.Fatal("CreateWithOutbox не вызван с платёжом и outbox'ом")
		}
		if o.ID == uuid.Nil {
			t.Error("outbox.ID пустой")
		}
		if o.Topic != TopicPaymentNew {
			t.Errorf("outbox.Topic = %q, ожидаю %q", o.Topic, TopicPaymentNew)
		}
		wantPayload, _ := json.Marshal(map[string]string{"payment_id": p.ID.String()})
		if string(o.Payload) != string(wantPayload) {
			t.Errorf("outbox.Payload = %s, ожидаю %s", o.Payload, wantPayload)
		}
	})

	t.Run("реплей при совпавшем request_hash — существующий платёж", func(t *testing.T) {
		hash := hashValidBody(t, string(validPaymentBody))
		existing := existingPayment(&hash)
		repo := &paymentRepoFake{createErr: domain.ErrIdempotencyKeyTaken, keyPayment: existing}
		svc := NewPaymentService(repo)

		res, err := svc.CreatePayment(ctx, validPaymentBody, "key-1")
		if err != nil {
			t.Fatalf("CreatePayment вернул ошибку: %v", err)
		}
		if !res.Replayed {
			t.Fatal("Replayed = false при реплея")
		}
		if res.Payment != existing {
			t.Error("реплей вернул не существующий платёж")
		}
	})

	t.Run("реплей записи без request_hash (backward compatibility)", func(t *testing.T) {
		existing := existingPayment(nil)
		repo := &paymentRepoFake{createErr: domain.ErrIdempotencyKeyTaken, keyPayment: existing}
		svc := NewPaymentService(repo)

		res, err := svc.CreatePayment(ctx, validPaymentBody, "key-1")
		if err != nil {
			t.Fatalf("CreatePayment вернул ошибку: %v", err)
		}
		if !res.Replayed {
			t.Fatal("Replayed = false при записи с NULL request_hash")
		}
	})

	t.Run("другое тело по занятому ключу — 409 с точным detail", func(t *testing.T) {
		otherHash := hashValidBody(t, `{"amount":"999.99","currency":"RUB","webhook_url":"https://example.com/wh"}`)
		repo := &paymentRepoFake{createErr: domain.ErrIdempotencyKeyTaken, keyPayment: existingPayment(&otherHash)}
		svc := NewPaymentService(repo)

		_, err := svc.CreatePayment(ctx, validPaymentBody, "key-1")
		if !errors.Is(err, ErrIdempotencyKeyUsed) {
			t.Fatalf("ошибка = %v, ожидаю ErrIdempotencyKeyUsed", err)
		}
		want := "Idempotency-Key already used with a different request body"
		if err.Error() != want {
			t.Errorf("detail = %q, ожидаю точную строку %q", err.Error(), want)
		}
	})

	t.Run("ключ занят, но записи нет — 409 Payment conflict", func(t *testing.T) {
		repo := &paymentRepoFake{createErr: domain.ErrIdempotencyKeyTaken, keyErr: domain.ErrPaymentNotFound}
		svc := NewPaymentService(repo)

		_, err := svc.CreatePayment(ctx, validPaymentBody, "key-1")
		if !errors.Is(err, ErrPaymentConflict) {
			t.Fatalf("ошибка = %v, ожидаю ErrPaymentConflict", err)
		}
	})

	t.Run("ошибка хранилища пробрасывается обёрнутой", func(t *testing.T) {
		cause := errors.New("disk full")
		repo := &paymentRepoFake{createErr: cause}
		svc := NewPaymentService(repo)

		_, err := svc.CreatePayment(ctx, validPaymentBody, "key-1")
		if !errors.Is(err, cause) {
			t.Fatalf("ошибка = %v, ожидаю обёрнутую %v", err, cause)
		}
	})

	t.Run("невалидное тело — ValidationError со всеми нарушениями", func(t *testing.T) {
		svc := NewPaymentService(&paymentRepoFake{})
		body := []byte(`{"amount":"0","currency":"GBP","metadata":[1]}`)

		_, err := svc.CreatePayment(ctx, body, "")
		var ve *ValidationError
		if !errors.As(err, &ve) {
			t.Fatalf("ошибка = %v, ожидаю *ValidationError", err)
		}
		// Порядок нарушений: сначала заголовок, затем поля схемы
		// (amount, currency, description, metadata, webhook_url).
		want := []FieldError{
			{Loc: []string{"header", "Idempotency-Key"}, Msg: msgFieldRequired, Type: typeMissing},
			{Loc: []string{"body", "amount"}, Msg: msgGreaterZero, Type: typeGreaterThan},
			{Loc: []string{"body", "currency"}, Msg: msgCurrencyEnum, Type: typeEnum},
			{Loc: []string{"body", "metadata"}, Msg: msgDictType, Type: typeDictType},
			{Loc: []string{"body", "webhook_url"}, Msg: msgFieldRequired, Type: typeMissing},
		}
		if len(ve.Errors) != len(want) {
			t.Fatalf("нарушений = %d, ожидаю %d: %+v", len(ve.Errors), len(want), ve.Errors)
		}
		for i, w := range want {
			got := ve.Errors[i]
			if !slices.Equal(got.Loc, w.Loc) || got.Msg != w.Msg || got.Type != w.Type {
				t.Errorf("нарушение %d = %+v, ожидаю %+v", i, got, w)
			}
		}
	})

	t.Run("webhook_url без path — хранится в нормализованной форме", func(t *testing.T) {
		repo := &paymentRepoFake{}
		svc := NewPaymentService(repo)

		body := []byte(`{"amount":"10.00","currency":"RUB","webhook_url":"https://example.com"}`)
		res, err := svc.CreatePayment(ctx, body, "key-1")
		if err != nil {
			t.Fatalf("CreatePayment вернул ошибку: %v", err)
		}
		if res.Payment.WebhookURL != "https://example.com/" {
			t.Errorf("WebhookURL = %q, ожидаю нормализованную форму %q", res.Payment.WebhookURL, "https://example.com/")
		}
	})
}

func TestValidateWebhookURLNormalization(t *testing.T) {
	t.Run("пустой path — нормализация к «/»", func(t *testing.T) {
		cases := []struct {
			in   string
			want string
		}{
			{"https://example.com", "https://example.com/"},
			{"http://example.com", "http://example.com/"},
			{"https://example.com:8080", "https://example.com:8080/"},
			{"https://example.com?x=1", "https://example.com/?x=1"},
			{"https://user:pass@example.com", "https://user:pass@example.com/"},
		}
		for _, tc := range cases {
			t.Run(tc.in, func(t *testing.T) {
				got, msg, typ, ok := validateWebhookURL(tc.in)
				if !ok {
					t.Fatalf("validateWebhookURL(%q) отклонил URL: %s/%s", tc.in, typ, msg)
				}
				if got != tc.want {
					t.Errorf("нормализованный = %q, ожидаю %q", got, tc.want)
				}
			})
		}
	})

	t.Run("непустой path — без изменений", func(t *testing.T) {
		for _, in := range []string{
			"https://example.com/wh",
			"https://example.com/a/b?c=d#f",
			"https://example.com:8080/x", // нестандартный порт сохраняется
			"http://example.com:8080/x",
		} {
			got, _, _, ok := validateWebhookURL(in)
			if !ok {
				t.Fatalf("validateWebhookURL(%q) отклонил URL", in)
			}
			if got != in {
				t.Errorf("нормализованный = %q, ожидаю %q", got, in)
			}
		}
	})

	t.Run("хост в нижнем регистре, дефолтный порт опущен", func(t *testing.T) {
		cases := []struct {
			in   string
			want string
		}{
			{"HTTPS://Example.COM:443/x", "https://example.com/x"},
			{"http://EXAMPLE.com:80/x", "http://example.com/x"},
			{"https://Example.COM", "https://example.com/"},
		}
		for _, tc := range cases {
			t.Run(tc.in, func(t *testing.T) {
				got, msg, typ, ok := validateWebhookURL(tc.in)
				if !ok {
					t.Fatalf("validateWebhookURL(%q) отклонил URL: %s/%s", tc.in, typ, msg)
				}
				if got != tc.want {
					t.Errorf("нормализованный = %q, ожидаю %q", got, tc.want)
				}
			})
		}
	})
}

// amountBody — минимальное валидное тело, где amount подставляется
// как есть (строковой или числовой JSON-формой).
func amountBody(amountJSON string) []byte {
	return []byte(`{"amount":` + amountJSON + `,"currency":"RUB","webhook_url":"https://example.com/wh"}`)
}

func TestValidatePaymentRequestAmount(t *testing.T) {
	t.Run("строковая и числовая формы — одна каноническая форма", func(t *testing.T) {
		cases := []struct {
			name       string
			amountJSON string
			want       string
		}{
			{"строка, один знак", `"1500.5"`, "1500.50"},
			{"число, один знак", `1500.5`, "1500.50"},
			{"строка, два знака", `"100.50"`, "100.50"},
			{"число, целое", `10`, "10.00"},
			{"строка, целое", `"10"`, "10.00"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				v, err := validatePaymentRequest(amountBody(tc.amountJSON), "key-1")
				if err != nil {
					t.Fatalf("validatePaymentRequest вернул ошибку: %v", err)
				}
				if v.amount != tc.want {
					t.Errorf("amount = %q, ожидаю каноническую форму %q", v.amount, tc.want)
				}
			})
		}
	})

	t.Run("числовая форма принимается — платёж с каноническим amount", func(t *testing.T) {
		repo := &paymentRepoFake{}
		svc := NewPaymentService(repo)

		res, err := svc.CreatePayment(context.Background(), amountBody(`1500.5`), "key-1")
		if err != nil {
			t.Fatalf("CreatePayment вернул ошибку: %v", err)
		}
		if res.Replayed {
			t.Fatal("Replayed = true при создании нового платежа")
		}
		if repo.created.Amount != "1500.50" {
			t.Errorf("Amount = %q, ожидаю %q", repo.created.Amount, "1500.50")
		}
	})

	t.Run("нечисловые типы — 422 с нарушением body.amount", func(t *testing.T) {
		cases := []struct {
			name       string
			amountJSON string
		}{
			{"bool", `true`},
			{"null", `null`},
			{"массив", `[10]`},
			{"объект", `{"v":10}`},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := validatePaymentRequest(amountBody(tc.amountJSON), "key-1")
				var ve *ValidationError
				if !errors.As(err, &ve) {
					t.Fatalf("ошибка = %v, ожидаю *ValidationError", err)
				}
				if len(ve.Errors) != 1 {
					t.Fatalf("нарушений = %d, ожидаю 1: %+v", len(ve.Errors), ve.Errors)
				}
				fe := ve.Errors[0]
				if !slices.Equal(fe.Loc, []string{"body", "amount"}) {
					t.Errorf("loc = %v, ожидаю [body amount]", fe.Loc)
				}
				if fe.Msg != msgDecimalType || fe.Type != typeDecimalType {
					t.Errorf("msg/type = %q/%q, ожидаю %q/%q", fe.Msg, fe.Type, msgDecimalType, typeDecimalType)
				}
			})
		}
	})

	// Классы ошибок amount маппятся на типы pydantic (F22).
	t.Run("грамматика amount — типы нарушений pydantic", func(t *testing.T) {
		cases := []struct {
			name       string
			amountJSON string
			msg        string
			typ        string
		}{
			{"ноль", `"0"`, msgGreaterZero, typeGreaterThan},
			{"три знака после точки", `"10.505"`, msgDecimalMaxPlaces, typeDecimalMaxPlaces},
			{"несколько знаков через экспоненту", `1e-7`, msgDecimalMaxPlaces, typeDecimalMaxPlaces},
			{"сверх максимума", `"100000000.00"`, msgLessMaxAmount, typeLessThanEqual},
			{"не число", `"1abc"`, msgDecimalParsing, typeDecimalParsing},
			{"NaN", `"NaN"`, msgFiniteNumber, typeFiniteNumber},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := validatePaymentRequest(amountBody(tc.amountJSON), "key-1")
				var ve *ValidationError
				if !errors.As(err, &ve) {
					t.Fatalf("ошибка = %v, ожидаю *ValidationError", err)
				}
				if len(ve.Errors) != 1 {
					t.Fatalf("нарушений = %d, ожидаю 1: %+v", len(ve.Errors), ve.Errors)
				}
				fe := ve.Errors[0]
				if !slices.Equal(fe.Loc, []string{"body", "amount"}) || fe.Msg != tc.msg || fe.Type != tc.typ {
					t.Errorf("нарушение = %+v, ожидаю [body amount] %q/%q", fe, tc.msg, tc.typ)
				}
			})
		}
	})

	t.Run("отсутствует amount — field required", func(t *testing.T) {
		_, err := validatePaymentRequest(
			[]byte(`{"currency":"RUB","webhook_url":"https://example.com/wh"}`), "key-1")
		var ve *ValidationError
		if !errors.As(err, &ve) {
			t.Fatalf("ошибка = %v, ожидаю *ValidationError", err)
		}
		if len(ve.Errors) != 1 {
			t.Fatalf("нарушений = %d, ожидаю 1: %+v", len(ve.Errors), ve.Errors)
		}
		fe := ve.Errors[0]
		if !slices.Equal(fe.Loc, []string{"body", "amount"}) || fe.Msg != msgFieldRequired || fe.Type != typeMissing {
			t.Errorf("нарушение = %+v, ожидаю [body amount] %q/%q", fe, msgFieldRequired, typeMissing)
		}
	})
}

func TestGetPayment(t *testing.T) {
	ctx := context.Background()
	id := uuid.MustParse("22222222-2222-2222-2222-222222222222")

	t.Run("успешное чтение", func(t *testing.T) {
		p := existingPayment(nil)
		svc := NewPaymentService(&paymentRepoFake{getPayment: p})

		got, err := svc.GetPayment(ctx, id)
		if err != nil {
			t.Fatalf("GetPayment вернул ошибку: %v", err)
		}
		if got != p {
			t.Error("GetPayment вернул не хранилищный платёж")
		}
	})

	t.Run("отсутствие записи — ErrPaymentNotFound", func(t *testing.T) {
		svc := NewPaymentService(&paymentRepoFake{getErr: domain.ErrPaymentNotFound})

		_, err := svc.GetPayment(ctx, id)
		if !errors.Is(err, domain.ErrPaymentNotFound) {
			t.Fatalf("ошибка = %v, ожидаю domain.ErrPaymentNotFound", err)
		}
	})
}
