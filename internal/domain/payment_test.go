package domain

import (
	"encoding/json"
	"errors"
	"testing"
)

func TestValidateAmount(t *testing.T) {
	valid := []struct {
		name string
		in   string
		want string
	}{
		{"2 знака после точки", "1500.50", "1500.50"},
		{"минимальная сумма", "0.01", "0.01"},
		{"максимальная сумма", "99999999.99", "99999999.99"},
		// 0–1 знак после точки эталон принимает (pydantic decimal_places=2):
		// нормализуется до двух знаков, как NUMERIC(10,2).
		{"один знак нормализуется", "1500.5", "1500.50"},
		{"целое нормализуется", "10", "10.00"},
		{"один знак нормализуется 2", "10.5", "10.50"},
		{"лишние хвостовые нули", "10.500", "10.50"},
		// Формы, которые эталон принимает после нормализации.
		{"знак плюс", "+10", "10.00"},
		{"пробелы по краям", " 10 ", "10.00"},
		{"пробелы по краям 2", "  12.34  ", "12.34"},
		{"ведущая точка", ".5", "0.50"},
		{"точка без дробной части", "10.", "10.00"},
		{"экспонента", "1e3", "1000.00"},
		{"экспонента со знаком", "1.5e2", "150.00"},
		{"ведущие нули", "007", "7.00"},
		{"одна десятая", "0.1", "0.10"},
		// Нормализация до двух знаков (round-half-up, как в NUMERIC).
		{"29 девяток округляется до 0.01", "0.0099999999999999999999999999999", "0.01"},
		// Глубокая экспонента: normalize → 0, проверка decimal_places
		// проходит; каноническая форма — 0.00 (эталоном принимается).
		{"глубокая отрицательная экспонента", "1e-999999999999", "0.00"},
	}
	for _, tc := range valid {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ValidateAmount(tc.in)
			if err != nil {
				t.Fatalf("ValidateAmount(%q) вернула ошибку: %v", tc.in, err)
			}
			if got != tc.want {
				t.Fatalf("ValidateAmount(%q) = %q, ожидаю %q", tc.in, got, tc.want)
			}
		})
	}

	invalid := []struct {
		name string
		in   string
		kind AmountErrorKind
	}{
		// greater_than: ноль и отрицательные.
		{"ноль", "0", AmountErrorNotPositive},
		{"ноль со знаками", "0.000", AmountErrorNotPositive},
		{"отрицательная ноль", "-0", AmountErrorNotPositive},
		{"отрицательная", "-1.00", AmountErrorNotPositive},
		{"отрицательная 2", "-10.50", AmountErrorNotPositive},
		{"отрицательная с глубокой экспонентой", "-1e-999999999999", AmountErrorNotPositive},
		{"отрицательная сверх максимума", "-100000000.00", AmountErrorNotPositive},
		// less_than_equal.
		{"превышение максимума", "100000000.00", AmountErrorTooLarge},
		{"сверх максимума через экспоненту", "1e9999999999", AmountErrorTooLarge},
		// decimal_max_places: проверка знаков идёт раньше диапазонов.
		{"три знака после точки", "10.555", AmountErrorTooManyDigits},
		{"три знака после точки 2", "10.505", AmountErrorTooManyDigits},
		{"три знака на максимуме", "99999999.991", AmountErrorTooManyDigits},
		{"минимально недопустимая", "0.005", AmountErrorTooManyDigits},
		{"отрицательная с тремя знаками", "-10.555", AmountErrorTooManyDigits},
		{"отрицательная минимальная", "-0.005", AmountErrorTooManyDigits},
		{"сверх максимума с тремя знаками", "100000000.505", AmountErrorTooManyDigits},
		{"сверх максимума с тремя знаками 2", "100000000.001", AmountErrorTooManyDigits},
		{"мелкая экспонента", "1e-7", AmountErrorTooManyDigits},
		{"мелкая экспонента 2", "12.34e-30", AmountErrorTooManyDigits},
		{"экспонента на границе контекста", "1e-1000000", AmountErrorTooManyDigits},
		// decimal_parsing.
		{"пустая строка", "", AmountErrorParsing},
		{"только знак плюс", "+", AmountErrorParsing},
		{"только знак минус", "-", AmountErrorParsing},
		{"пробел внутри", "1 0", AmountErrorParsing},
		{"две точки", "10.50.5", AmountErrorParsing},
		{"шестнадцатеричная", "0x10", AmountErrorParsing},
		{"дробная экспонента", "1e1.5", AmountErrorParsing},
		{"только точка", ".", AmountErrorParsing},
		{"экспонента без цифр", "1e", AmountErrorParsing},
		{"экспонента длиннее 18 цифр", "1e99999999999999999999", AmountErrorParsing},
		// finite_number.
		{"NaN", "NaN", AmountErrorNotFinite},
		{"sNaN", "sNaN", AmountErrorNotFinite},
		{"Infinity", "Infinity", AmountErrorNotFinite},
		{"-Infinity", "-Infinity", AmountErrorNotFinite},
		{"inf", "inf", AmountErrorNotFinite},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ValidateAmount(tc.in)
			if !errors.Is(err, ErrInvalidAmount) {
				t.Fatalf("ValidateAmount(%q) = %v, ожидаю ошибку %v", tc.in, err, ErrInvalidAmount)
			}
			ae := &AmountError{}
			if !errors.As(err, &ae) {
				t.Fatalf("ошибка %v не *AmountError", err)
			}
			if ae.Kind != tc.kind {
				t.Fatalf("ValidateAmount(%q): kind = %q, ожидаю %q", tc.in, ae.Kind, tc.kind)
			}
		})
	}
}

func TestPaymentStatusJSON(t *testing.T) {
	t.Run("marshal: БД UPPERCASE в JSON lowercase", func(t *testing.T) {
		cases := []struct {
			status PaymentStatus
			want   string
		}{
			{PaymentStatusPending, `"pending"`},
			{PaymentStatusSucceeded, `"succeeded"`},
			{PaymentStatusFailed, `"failed"`},
		}
		for _, tc := range cases {
			t.Run(tc.status.String(), func(t *testing.T) {
				data, err := json.Marshal(tc.status)
				if err != nil {
					t.Fatalf("Marshal(%q) вернул ошибку: %v", tc.status, err)
				}
				if string(data) != tc.want {
					t.Fatalf("Marshal(%q) = %s, ожидаю %s", tc.status, data, tc.want)
				}
			})
		}
	})

	t.Run("unmarshal: JSON lowercase в БД UPPERCASE", func(t *testing.T) {
		cases := []struct {
			raw  string
			want PaymentStatus
		}{
			{`"pending"`, PaymentStatusPending},
			{`"succeeded"`, PaymentStatusSucceeded},
			{`"failed"`, PaymentStatusFailed},
		}
		for _, tc := range cases {
			t.Run(tc.raw, func(t *testing.T) {
				var got PaymentStatus
				if err := json.Unmarshal([]byte(tc.raw), &got); err != nil {
					t.Fatalf("Unmarshal(%s) вернул ошибку: %v", tc.raw, err)
				}
				if got != tc.want {
					t.Fatalf("Unmarshal(%s) = %q, ожидаю %q", tc.raw, got, tc.want)
				}
			})
		}
	})

	t.Run("unmarshal отклоняет UPPERCASE, смешанный регистр и неизвестный", func(t *testing.T) {
		for _, raw := range []string{`"PENDING"`, `"Pending"`, `"SUCCESS"`, `"unknown"`} {
			t.Run(raw, func(t *testing.T) {
				var got PaymentStatus
				err := json.Unmarshal([]byte(raw), &got)
				if !errors.Is(err, ErrInvalidPaymentStatus) {
					t.Fatalf("Unmarshal(%s) = %v (получено %q), ожидаю %v", raw, err, got, ErrInvalidPaymentStatus)
				}
			})
		}
	})
}

func TestCurrencyJSON(t *testing.T) {
	t.Run("marshal: JSON UPPERCASE", func(t *testing.T) {
		cases := []struct {
			cur  Currency
			want string
		}{
			{CurrencyRUB, `"RUB"`},
			{CurrencyUSD, `"USD"`},
			{CurrencyEUR, `"EUR"`},
		}
		for _, tc := range cases {
			t.Run(tc.cur.String(), func(t *testing.T) {
				data, err := json.Marshal(tc.cur)
				if err != nil {
					t.Fatalf("Marshal(%q) вернул ошибку: %v", tc.cur, err)
				}
				if string(data) != tc.want {
					t.Fatalf("Marshal(%q) = %s, ожидаю %s", tc.cur, data, tc.want)
				}
			})
		}
	})

	t.Run("unmarshal: JSON UPPERCASE", func(t *testing.T) {
		cases := []struct {
			raw  string
			want Currency
		}{
			{`"RUB"`, CurrencyRUB},
			{`"USD"`, CurrencyUSD},
			{`"EUR"`, CurrencyEUR},
		}
		for _, tc := range cases {
			t.Run(tc.raw, func(t *testing.T) {
				var got Currency
				if err := json.Unmarshal([]byte(tc.raw), &got); err != nil {
					t.Fatalf("Unmarshal(%s) вернул ошибку: %v", tc.raw, err)
				}
				if got != tc.want {
					t.Fatalf("Unmarshal(%s) = %q, ожидаю %q", tc.raw, got, tc.want)
				}
			})
		}
	})

	t.Run("unmarshal отклоняет lowercase, смешанный регистр и неизвестную", func(t *testing.T) {
		for _, raw := range []string{`"rub"`, `"Usd"`, `"GBP"`} {
			t.Run(raw, func(t *testing.T) {
				var got Currency
				err := json.Unmarshal([]byte(raw), &got)
				if !errors.Is(err, ErrInvalidCurrency) {
					t.Fatalf("Unmarshal(%s) = %v (получено %q), ожидаю %v", raw, err, got, ErrInvalidCurrency)
				}
			})
		}
	})
}

func TestDeliveryStatusJSON(t *testing.T) {
	t.Run("marshal: БД UPPERCASE в JSON lowercase", func(t *testing.T) {
		cases := []struct {
			status DeliveryStatus
			want   string
		}{
			{DeliveryStatusPending, `"pending"`},
			{DeliveryStatusSent, `"sent"`},
			{DeliveryStatusFailed, `"failed"`},
		}
		for _, tc := range cases {
			t.Run(tc.status.String(), func(t *testing.T) {
				data, err := json.Marshal(tc.status)
				if err != nil {
					t.Fatalf("Marshal(%q) вернул ошибку: %v", tc.status, err)
				}
				if string(data) != tc.want {
					t.Fatalf("Marshal(%q) = %s, ожидаю %s", tc.status, data, tc.want)
				}
			})
		}
	})

	t.Run("unmarshal: JSON lowercase в БД UPPERCASE", func(t *testing.T) {
		cases := []struct {
			raw  string
			want DeliveryStatus
		}{
			{`"pending"`, DeliveryStatusPending},
			{`"sent"`, DeliveryStatusSent},
			{`"failed"`, DeliveryStatusFailed},
		}
		for _, tc := range cases {
			t.Run(tc.raw, func(t *testing.T) {
				var got DeliveryStatus
				if err := json.Unmarshal([]byte(tc.raw), &got); err != nil {
					t.Fatalf("Unmarshal(%s) вернул ошибку: %v", tc.raw, err)
				}
				if got != tc.want {
					t.Fatalf("Unmarshal(%s) = %q, ожидаю %q", tc.raw, got, tc.want)
				}
			})
		}
	})

	t.Run("unmarshal отклоняет UPPERCASE, смешанный регистр и неизвестный", func(t *testing.T) {
		for _, raw := range []string{`"PENDING"`, `"Sent"`, `"DELIVERED"`} {
			t.Run(raw, func(t *testing.T) {
				var got DeliveryStatus
				err := json.Unmarshal([]byte(raw), &got)
				if !errors.Is(err, ErrInvalidDeliveryStatus) {
					t.Fatalf("Unmarshal(%s) = %v (получено %q), ожидаю %v", raw, err, got, ErrInvalidDeliveryStatus)
				}
			})
		}
	})
}
