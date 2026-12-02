package main

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

// capacity — размер кольцевого буфера: последние 100 записей
// (спецификация §10, эталон deque(maxlen=100)).
const capacity = 100

// maxRequestBodyBytes — предел тела входящего вебхука (1 МиБ): тот же
// лимит, что у API (internal/handler), превышение — 413.
const maxRequestBodyBytes = 1 << 20

// maskedHeaderValue — заглушка вместо значения чувствительного
// заголовка в логах и сохранённых записях.
const maskedHeaderValue = "***"

// sensitiveHeaders — заголовки, значения которых не пишут в логи и
// хранилище (утечка креденшелов/cookie в вывод devtools). Ключи — в
// нижнем регистре, как в flattenHeaders.
var sensitiveHeaders = map[string]struct{}{
	"authorization": {},
	"cookie":        {},
	"set-cookie":    {},
	"x-api-key":     {},
}

// maskSensitiveHeaders заменяет значения чувствительных заголовков
// заглушкой; map только что создан flattenHeaders — изменение
// on-the-fly безопасно.
func maskSensitiveHeaders(h map[string]string) map[string]string {
	for k := range h {
		if _, ok := sensitiveHeaders[k]; ok {
			h[k] = maskedHeaderValue
		}
	}
	return h
}

// webhook — сохранённая запись входящего вебхука.
type webhook struct {
	// ReceivedAt — время получения, ISO 8601 UTC.
	ReceivedAt string `json:"received_at"`
	// Headers — заголовки запроса (ключи в нижнем регистре, одно
	// значение на ключ — как dict(request.headers) в эталоне);
	// чувствительные — замаскированы (maskSensitiveHeaders).
	Headers map[string]string `json:"headers"`
	// Body — распарсенное JSON-тело; при невалидном JSON — сырая строка.
	Body any `json:"body"`
}

// storage — кольцевой буфер последних capacity записей под sync.Mutex
// (спецификация §14.4).
type storage struct {
	mu sync.Mutex

	ring   []webhook
	pos    int // индекс следующей перезаписываемой (самой старой) ячейки
	filled int // число заполненных ячеек (<= capacity)
}

func newStorage() *storage {
	return &storage{ring: make([]webhook, capacity)}
}

// append сохраняет запись, вытесняя самую старую при переполнении.
func (s *storage) append(rec webhook) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ring[s.pos] = rec
	s.pos = (s.pos + 1) % capacity
	if s.filled < capacity {
		s.filled++
	}
}

// list возвращает сохранённые записи от новых к старым (пустой срез,
// если записей нет).
func (s *storage) list() []webhook {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]webhook, 0, s.filled)
	// Самая новая запись — в ячейке перед pos; идём по кольцу назад.
	for i := 0; i < s.filled; i++ {
		idx := (s.pos - 1 - i + 2*capacity) % capacity
		out = append(out, s.ring[idx])
	}
	return out
}

// readBody читает тело запроса (лимит maxRequestBodyBytes) и парсит
// его как JSON; невалидный JSON сохраняется как сырая строка
// (dev-инструмент не должен падать на ручных пробных запросах).
// Ошибка возвращается только при превышении лимита.
func readBody(w http.ResponseWriter, r *http.Request) (any, error) {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
	data, err := io.ReadAll(r.Body)
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return nil, tooLarge
	}
	// Нелимитный сбой чтения (обрыв соединения) — сохранить прочитанное.
	return parseJSONBody(data), nil
}

// parseJSONBody — тело как JSON; невалидный JSON — сырая строка.
func parseJSONBody(data []byte) any {
	var v any
	if err := json.Unmarshal(data, &v); err != nil {
		return string(data)
	}
	return v
}

// flattenHeaders — заголовки запроса как map нижнего регистра с первым
// значением на ключ (семантика dict(request.headers) из эталона).
func flattenHeaders(h http.Header) map[string]string {
	out := make(map[string]string, len(h))
	for k, v := range h {
		if len(v) == 0 {
			continue
		}
		out[strings.ToLower(k)] = v[0]
	}
	return out
}

// nowUTC — текущее время в формате ISO 8601 UTC.
func nowUTC() string {
	return time.Now().UTC().Format(time.RFC3339)
}
