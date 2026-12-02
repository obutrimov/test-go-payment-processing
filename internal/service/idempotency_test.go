package service

import (
	"regexp"
	"testing"
)

// sha256HexPattern — 64 hex-символа, как у SHA-256.
var sha256HexPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

// hashValidBody считает request_hash валидного тела через тот же путь,
// что и CreatePayment: validatePaymentRequest + RequestHash.
func hashValidBody(t *testing.T, body string) string {
	t.Helper()
	v, err := validatePaymentRequest([]byte(body), "key-1")
	if err != nil {
		t.Fatalf("validatePaymentRequest(%s) вернул ошибку: %v", body, err)
	}
	return RequestHash(v)
}

func TestRequestHash(t *testing.T) {
	base := `{"amount":"1500.50","currency":"RUB","description":"order","metadata":{"sku":"A-100"},"webhook_url":"https://example.com/wh"}`

	t.Run("разный порядок ключей даёт одинаковый хеш, включая вложенные metadata", func(t *testing.T) {
		bodyB := `{"webhook_url":"https://example.com/wh","metadata":{"sku":"A-100"},"currency":"RUB","amount":"1500.50","description":"order"}`
		hashA := hashValidBody(t, base)
		hashB := hashValidBody(t, bodyB)
		if hashA != hashB {
			t.Fatalf("хеш зависит от порядка ключей: %s != %s", hashA, hashB)
		}
		if hashAgain := hashValidBody(t, base); hashAgain != hashA {
			t.Fatalf("хеш нестабилен: %s != %s", hashAgain, hashA)
		}
	})

	t.Run("null-дефолты и лишние поля не меняют хеш", func(t *testing.T) {
		// Тело без description/metadata: обе колонки канонически null.
		minimal := `{"amount":"1500.50","currency":"RUB","webhook_url":"https://example.com/wh"}`
		minimalHash := hashValidBody(t, minimal)
		cases := []struct {
			name string
			body string
		}{
			{"metadata явным null", `{"amount":"1500.50","currency":"RUB","metadata":null,"webhook_url":"https://example.com/wh"}`},
			{"description явным null", `{"amount":"1500.50","currency":"RUB","description":null,"webhook_url":"https://example.com/wh"}`},
			{"оба поля явными null", `{"amount":"1500.50","currency":"RUB","description":null,"metadata":null,"webhook_url":"https://example.com/wh"}`},
			{"лишние поля отбрасываются", `{"amount":"1500.50","currency":"RUB","webhook_url":"https://example.com/wh","unknown":"x","extra":[1,2]}`},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if got := hashValidBody(t, tc.body); got != minimalHash {
					t.Fatalf("хеш %s отличается от базового %s", got, minimalHash)
				}
			})
		}
	})

	t.Run("порядок ключей metadata на всех уровнях не меняет хеш", func(t *testing.T) {
		a := hashValidBody(t, `{"amount":"1500.50","currency":"RUB","webhook_url":"https://example.com/wh","metadata":{"b":1,"a":{"y":true,"x":[1,2]}}}`)
		b := hashValidBody(t, `{"webhook_url":"https://example.com/wh","currency":"RUB","metadata":{"a":{"x":[1,2],"y":true},"b":1},"amount":"1500.50"}`)
		if a != b {
			t.Fatalf("хеш зависит от порядка ключей metadata: %s != %s", a, b)
		}
	})

	t.Run("формы amount с равным значением дают один хеш", func(t *testing.T) {
		want := hashValidBody(t, `{"amount":"1500.50","currency":"RUB","webhook_url":"https://example.com/wh"}`)
		cases := []struct {
			name string
			body string
		}{
			{"1500.5 против 1500.50", `{"amount":"1500.5","currency":"RUB","webhook_url":"https://example.com/wh"}`},
			{"число 1500.5 против строки 1500.50", `{"amount":1500.5,"currency":"RUB","webhook_url":"https://example.com/wh"}`},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if got := hashValidBody(t, tc.body); got != want {
					t.Fatalf("хеш %s отличается от хеша «1500.50» %s", got, want)
				}
			})
		}

		want10 := hashValidBody(t, `{"amount":"10.00","currency":"RUB","webhook_url":"https://example.com/wh"}`)
		cases10 := []struct {
			name string
			body string
		}{
			{"1e1 против 10.00", `{"amount":"1e1","currency":"RUB","webhook_url":"https://example.com/wh"}`},
			{"число 10 против 10.00", `{"amount":10,"currency":"RUB","webhook_url":"https://example.com/wh"}`},
		}
		for _, tc := range cases10 {
			t.Run(tc.name, func(t *testing.T) {
				if got := hashValidBody(t, tc.body); got != want10 {
					t.Fatalf("хеш %s отличается от хеша «10.00» %s", got, want10)
				}
			})
		}
	})

	t.Run("webhook_url нормализуется в хеше (регистр, дефолтный порт)", func(t *testing.T) {
		wantHTTPS := hashValidBody(t, `{"amount":"10.00","currency":"RUB","webhook_url":"https://example.com/wh"}`)
		if got := hashValidBody(t, `{"amount":"10.00","currency":"RUB","webhook_url":"HTTPS://EXAMPLE.com:443/wh"}`); got != wantHTTPS {
			t.Fatalf("хеш %s не совпал с нормализованным %s", got, wantHTTPS)
		}
		wantHTTP := hashValidBody(t, `{"amount":"10.00","currency":"RUB","webhook_url":"http://example.com/wh"}`)
		if got := hashValidBody(t, `{"amount":"10.00","currency":"RUB","webhook_url":"HTTP://EXAMPLE.com:80/wh"}`); got != wantHTTP {
			t.Fatalf("хеш %s не совпал с нормализованным %s", got, wantHTTP)
		}
	})

	t.Run("разные значения дают разные хеши", func(t *testing.T) {
		baseHash := hashValidBody(t, base)
		cases := []struct {
			name string
			body string
		}{
			{"другое значение amount", `{"amount":"1500.51","currency":"RUB","description":"order","metadata":{"sku":"A-100"},"webhook_url":"https://example.com/wh"}`},
			{"другая валюта", `{"amount":"1500.50","currency":"USD","description":"order","metadata":{"sku":"A-100"},"webhook_url":"https://example.com/wh"}`},
			{"другое вложенное значение metadata", `{"amount":"1500.50","currency":"RUB","description":"order","metadata":{"sku":"A-101"},"webhook_url":"https://example.com/wh"}`},
			{"другой webhook_url", `{"amount":"1500.50","currency":"RUB","description":"order","metadata":{"sku":"A-100"},"webhook_url":"https://example.com/other"}`},
			{"другая description", `{"amount":"1500.50","currency":"RUB","description":"order-2","metadata":{"sku":"A-100"},"webhook_url":"https://example.com/wh"}`},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if got := hashValidBody(t, tc.body); got == baseHash {
					t.Fatalf("хеш совпал при другом теле: %s", got)
				}
			})
		}
	})

	// Векторы вычислены независимо (sha256 по каноническому JSON схемы:
	// ключи отсортированы, без пробелов, description/metadata — null,
	// если не переданы).
	t.Run("хеш равен SHA-256 канонической формы (независимые векторы)", func(t *testing.T) {
		cases := []struct {
			name string
			body string
			want string
		}{
			{
				name: "минимальное тело — description и metadata в хеше null",
				body: `{"amount":"1.00","currency":"RUB","webhook_url":"https://example.com/wh"}`,
				want: "8a6ffd80f2d1ecee55b8a8ebdf69e2f349b110fe6f37b6afd279ad21b63d1723",
			},
			{
				name: "полное тело",
				body: base,
				want: "507b313610d76e55f74b0ca485a8bc8af7132748d7cf32d83a6114b607492328",
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if got := hashValidBody(t, tc.body); got != tc.want {
					t.Fatalf("хеш = %s, ожидаю %s", got, tc.want)
				}
			})
		}
	})

	t.Run("результат — 64 hex-символа", func(t *testing.T) {
		for _, body := range []string{
			base,
			`{"amount":"0.01","currency":"EUR","webhook_url":"http://localhost:9090/hook"}`,
		} {
			hash := hashValidBody(t, body)
			if !sha256HexPattern.MatchString(hash) {
				t.Fatalf("хеш %q не 64 hex-символа", hash)
			}
		}
	})
}
