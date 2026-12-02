package handler

import (
	"crypto/subtle"
	"net/http"
)

// apiKeyHeader — заголовок ключа API (спецификация §4).
const apiKeyHeader = "X-API-Key"

// requireAPIKey — middleware авторизации маршрутов /api/v1/*:
// заголовок X-API-Key сравнивается с ожидаемым ключом в постоянном
// времени (crypto/subtle, как hmac.compare_digest в эталоне).
// Отсутствие заголовка или несовпадение — 401
// {"detail": "Invalid or missing API Key"}.
//
// Пустой ключ проверяется до сравнения: это и короткое замыкание, как в
// эталоне (`if not api_key`), и сохраняет поведение 401, если в
// конфигурации API_KEY пустой (subtle.ConstantTimeCompare двух пустых
// строк вернул бы успех).
func (a *api) requireAPIKey(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get(apiKeyHeader)
		if key == "" || subtle.ConstantTimeCompare([]byte(key), []byte(a.apiKey)) != 1 {
			writeDetail(w, http.StatusUnauthorized, "Invalid or missing API Key")
			return
		}
		next.ServeHTTP(w, r)
	})
}
