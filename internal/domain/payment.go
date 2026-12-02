// Package domain — сущности и сентинель-ошибки домена процессинга платежей.
//
// Все временные метки — UTC. Поля-указатели соответствуют NULL-колонкам БД.
// Маппинг enum-типов: каноническое значение совпадает с представлением в БД
// (UPPERCASE), в JSON статусы передаются lowercase, валюта — UPPERCASE
// (как в эталоне, где значения enum Currency равны "RUB"/"USD"/"EUR").
package domain

import (
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

// Currency — валюта платежа.
type Currency string

const (
	CurrencyRUB Currency = "RUB"
	CurrencyUSD Currency = "USD"
	CurrencyEUR Currency = "EUR"
)

var allCurrencies = []Currency{CurrencyRUB, CurrencyUSD, CurrencyEUR}

// Valid — входит ли валюта в набор RUB/USD/EUR.
func (c Currency) Valid() bool { return slices.Contains(allCurrencies, c) }

func (c Currency) String() string { return string(c) }

func (c Currency) MarshalJSON() ([]byte, error) { return json.Marshal(string(c)) }

// UnmarshalJSON принимает только точное UPPERCASE-представление (как в эталоне).
func (c *Currency) UnmarshalJSON(data []byte) error {
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	parsed := Currency(raw)
	if !parsed.Valid() {
		return fmt.Errorf("%w: %q", ErrInvalidCurrency, raw)
	}
	*c = parsed
	return nil
}

// PaymentStatus — статус платежа. Каноническое значение — UPPERCASE
// (представление в БД), в JSON — lowercase.
type PaymentStatus string

const (
	PaymentStatusPending   PaymentStatus = "PENDING"
	PaymentStatusSucceeded PaymentStatus = "SUCCEEDED"
	PaymentStatusFailed    PaymentStatus = "FAILED"
)

var allPaymentStatuses = []PaymentStatus{PaymentStatusPending, PaymentStatusSucceeded, PaymentStatusFailed}

// Valid — входит ли статус в набор PENDING/SUCCEEDED/FAILED.
func (s PaymentStatus) Valid() bool { return slices.Contains(allPaymentStatuses, s) }

func (s PaymentStatus) String() string { return string(s) }

// IsTerminal — терминальное ли состояние (SUCCEEDED или FAILED).
func (s PaymentStatus) IsTerminal() bool {
	return s == PaymentStatusSucceeded || s == PaymentStatusFailed
}

func (s PaymentStatus) MarshalJSON() ([]byte, error) {
	return json.Marshal(strings.ToLower(string(s)))
}

// UnmarshalJSON принимает только lowercase-представление из JSON
// (UPPERCASE/смешанный регистр отклоняется, как в эталоне).
func (s *PaymentStatus) UnmarshalJSON(data []byte) error {
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	parsed := PaymentStatus(strings.ToUpper(raw))
	if !parsed.Valid() || raw != strings.ToLower(string(parsed)) {
		return fmt.Errorf("%w: %q", ErrInvalidPaymentStatus, raw)
	}
	*s = parsed
	return nil
}

// Payment — сущность таблицы payments.
// Amount хранит каноническое представление numeric(10,2) — ровно два знака
// после точки, например "1500.50".
type Payment struct {
	ID             uuid.UUID
	Amount         string
	Currency       Currency
	Status         PaymentStatus
	Description    *string
	Metadata       json.RawMessage
	IdempotencyKey string
	RequestHash    *string
	WebhookURL     string
	CreatedAt      time.Time
	UpdatedAt      time.Time
	ProcessedAt    *time.Time
}

// maxAmountCents — максимальная сумма 99999999.99 в центах.
const maxAmountCents int64 = 9999999999

// AmountErrorKind — класс ошибки валидации amount (составляет type ответа
// 422, msg — фиксированные тексты pydantic в слое service).
type AmountErrorKind string

const (
	// AmountErrorParsing — строка не является числом в грамматике
	// decimal (pydantic: decimal_parsing).
	AmountErrorParsing AmountErrorKind = "decimal_parsing"
	// AmountErrorNotFinite — NaN/Infinity (pydantic: finite_number).
	AmountErrorNotFinite AmountErrorKind = "finite_number"
	// AmountErrorNotPositive — сумма <= 0 (pydantic: greater_than).
	AmountErrorNotPositive AmountErrorKind = "greater_than"
	// AmountErrorTooLarge — сумма > 99999999.99 (pydantic:
	// less_than_equal).
	AmountErrorTooLarge AmountErrorKind = "less_than_equal"
	// AmountErrorTooManyDigits — ненулевые цифры за пределами двух знаков
	// после точки (pydantic: decimal_max_places).
	AmountErrorTooManyDigits AmountErrorKind = "decimal_max_places"
)

// AmountError — нарушение валидации amount с классом ошибки.
type AmountError struct {
	Kind  AmountErrorKind
	Value string
}

// Error оставляет служебный текст для логов; контракт API формирует
// service из Kind.
func (e *AmountError) Error() string {
	return fmt.Sprintf("invalid amount %s: %q", e.Kind, e.Value)
}

// Unwrap сохраняет совместимость с проверками errors.Is(err, ErrInvalidAmount).
func (e *AmountError) Unwrap() error { return ErrInvalidAmount }

func newAmountError(kind AmountErrorKind, value string) error {
	return &AmountError{Kind: kind, Value: value}
}

// ValidateAmount валидирует строковое представление суммы (грамматика
// pydantic Decimal с decimal_places=2) и возвращает каноническую форму
// с двумя знаками после точки ("1500.5" → "1500.50").
//
// Принимаются формы, точно представимые с ≤2 знаками после нормализации:
// необязательный знак (+10), пробелы по краям (" 10 "), ведущая точка
// (.5), экспонента (1e3), лишние хвостовые нули (10.500). Отклоняются:
// значения с ненулевыми цифрами за пределами двух знаков (10.505),
// ноль, отрицательные и суммы > 99999999.99.
func ValidateAmount(s string) (string, error) {
	text := strings.TrimSpace(s)
	if text == "" {
		return "", newAmountError(AmountErrorParsing, s)
	}
	neg := false
	if text[0] == '+' || text[0] == '-' {
		neg = text[0] == '-'
		text = text[1:]
	}
	// NaN/Infinity — валидные представления Decimal, но неконечные;
	// pydantic отвечает finite_number.
	switch strings.ToLower(text) {
	case "nan", "snan", "inf", "infinity":
		return "", newAmountError(AmountErrorNotFinite, s)
	}

	// Числовая часть: цифры, необязательная точка, необязательная
	// экспонента e±цифры.
	intDigits := 0
	fracLen := 0
	hasDot := false
	i := 0
	for i < len(text) && isDigit(text[i]) {
		i++
		intDigits++
	}
	if i < len(text) && text[i] == '.' {
		hasDot = true
		i++
		for i < len(text) && isDigit(text[i]) {
			i++
			fracLen++
		}
	}
	if intDigits+fracLen == 0 {
		return "", newAmountError(AmountErrorParsing, s)
	}
	digitsEnd := i
	expVal := int64(0)
	if i < len(text) && (text[i] == 'e' || text[i] == 'E') {
		i++
		expSign := int64(1)
		if i < len(text) && (text[i] == '+' || text[i] == '-') {
			if text[i] == '-' {
				expSign = -1
			}
			i++
		}
		expStart := i
		for i < len(text) && isDigit(text[i]) {
			i++
		}
		if i == expStart {
			return "", newAmountError(AmountErrorParsing, s)
		}
		if i-expStart > 18 {
			// Python Decimal не разбирает экспоненту длиннее 18 цифр
			// (предел int64) — decimal_parsing.
			return "", newAmountError(AmountErrorParsing, s)
		}
		expMag, _ := strconv.ParseInt(text[expStart:i], 10, 64)
		expVal = expSign * expMag
	}
	if i != len(text) {
		return "", newAmountError(AmountErrorParsing, s)
	}

	// Цифровой ряд без точки (intPart + fracPart) и десятичный exponent:
	// value = num × 10^(expVal - fracLen).
	num := text[:digitsEnd]
	if hasDot {
		num = strings.Replace(num, ".", "", 1)
	}

	isZero := true
	for _, c := range num {
		if c != '0' {
			isZero = false
			break
		}
	}
	if isZero {
		return "", newAmountError(AmountErrorNotPositive, s)
	}

	exp := expVal - int64(fracLen)
	// Хвостовые нули не несут информации: нормализуем exponent, пока
	// можно (10.500 → 105 × 10^-1).
	for exp < 0 && num[len(num)-1] == '0' {
		num = num[:len(num)-1]
		exp++
	}

	// Проверка decimal_places в pydantic-core двухступенчатая: ошибка
	// требует, чтобы и «сырые», и нормализованные (Decimal.normalize в
	// контексте prec=28, Emin=-999999) знаки после точки превышали 2.
	// «10.500» (сырые 3, нормализованные 1) и 0.00999…9 (29 девяток:
	// сырые 31, нормализованные 2) эталон принимает.
	rawDecimals := 0
	if rawExp := expVal - int64(fracLen); rawExp < 0 {
		rawDecimals = -int(rawExp)
	}
	if rawDecimals > 2 && normalizedDecimals(num, exp) > 2 {
		return "", newAmountError(AmountErrorTooManyDigits, s)
	}

	if neg {
		return "", newAmountError(AmountErrorNotPositive, s)
	}

	cents, ok := centsFrom(num, exp+2)
	if !ok {
		return "", newAmountError(AmountErrorTooLarge, s)
	}
	return fmt.Sprintf("%d.%02d", cents/100, cents%100), nil
}

// normalizedDecimals — знаки после точки значения после normalize
// (эмуляция контекста CPython: prec=28, Emin=-999999). num — цифровой ряд
// без хвостовых нулей, exp — десятичный exponent: value = num × 10^exp.
// Если значимых цифр больше 28 — округление до 28 значимых цифр
// (round-half-up, как в NUMERIC); если exponent последней значимой цифры
// ниже -1000026 (Emin-prec+1) — значение нормализуется в ноль.
func normalizedDecimals(num string, exp int64) int {
	sig := strings.TrimLeft(num, "0")
	d := len(sig)
	const keep = 28
	lastSigPlace := exp
	if d > keep {
		lastSigPlace = exp + int64(d) - keep
		roundUp := sig[keep] >= '5' // round-half-up, как в NUMERIC
		if roundUp {
			// Перенос через хвостовые 9 сохранённого префикса (префикс
			// из всех девяток превращается в 1×10^28).
			for k := keep - 1; k >= 0 && sig[k] == '9'; k-- {
				lastSigPlace++
			}
		} else {
			for k := keep - 1; k >= 0 && sig[k] == '0'; k-- {
				lastSigPlace++
			}
		}
	}
	if lastSigPlace < -1000026 {
		return 0
	}
	if lastSigPlace < 0 {
		return int(-lastSigPlace)
	}
	return 0
}

// centsFrom возвращает сумму в центах: round(num × 10^expCents).
// ok=false — значение превышает maxAmountCents.
func centsFrom(num string, expCents int64) (int64, bool) {
	sig := strings.TrimLeft(num, "0")
	d := len(sig)
	if expCents >= 0 {
		if expCents >= 10 || d > 10-int(expCents) {
			return 0, false
		}
		mantissa, _ := strconv.ParseInt(sig, 10, 64)
		pow := int64(1)
		for p := int64(0); p < expCents; p++ {
			pow *= 10
		}
		return mantissa * pow, true
	}
	// expCents < 0 — только для значений, прошедших проверку по
	// нормализации: либо значение < 0.01 (0 или 1 цент), либо у значения
	// нет разряда цента, но цифр много. m = -expCents.
	m := int(-expCents)
	switch {
	case d < m:
		return 0, true
	case d == m:
		// Разрядов цента нет, дробная часть ∈ [0.1, 1): округление
		// даёт 1, если первая цифра не меньше 5.
		if sig[0] >= '5' {
			return 1, true
		}
		return 0, true
	default:
		if d-m >= 11 {
			return 0, false
		}
		q, _ := strconv.ParseInt(sig[:d-m], 10, 64)
		if sig[d-m] >= '5' {
			q++
		}
		if q > maxAmountCents {
			return 0, false
		}
		return q, true
	}
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }
