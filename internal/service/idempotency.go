package service

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/url"
	"strings"
)

// RequestHash — SHA-256 (hex, 64 символа) канонической формы валидированной
// схемы: фиксированный набор полей с дефолтами, ключи отсортированы,
// без пробелов: amount — канонический "N.NN", currency, webhook_url —
// канонический URL, description и metadata — null при отсутствии.
//
// Лишние ключи тела отбрасываются и форма amount не важна
// ("1500.5" и "1500.50", число и строка), поэтому идемпотентный реплей
// одного и того же логического запроса не меняет хеш (реплей 200).
// Отступление от эталона в пользу корректности: эталон хеширует str(Decimal)
// и различает "1500.5" и "1500.50" (ложный 409).
func RequestHash(v *paymentVars) string {
	canonical := map[string]any{
		"amount":      v.amount,
		"currency":    string(v.currency),
		"webhook_url": canonicalWebhookURL(v.webhookURL),
		"description": nil,
		"metadata":    nil,
	}
	if v.description != nil {
		canonical["description"] = *v.description
	}
	if v.metadata != nil {
		// Канонизация ключей metadata на всех уровнях (у эталона
		// sort_keys=True рекурсивный); порядок массивов сохраняется.
		var normalized any
		if err := json.Unmarshal(v.metadata, &normalized); err == nil {
			canonical["metadata"] = normalized
		} else {
			canonical["metadata"] = json.RawMessage(v.metadata)
		}
	}
	// Все значения уже валидированы, маршалинг не может завершиться
	// ошибкой; encoding/json сортирует ключи maps на всех уровнях.
	b, _ := json.Marshal(canonical)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// canonicalWebhookURL — каноническая форма валидированного http(s)-URL,
// как str(HttpUrl) в эталоне: хост в нижнем регистре, userinfo сохранён,
// порт по умолчанию (http:80, https:443) опущен, пустой path → "/".
func canonicalWebhookURL(s string) string {
	u, err := url.Parse(s)
	if err != nil {
		return s // сюда попадают только валидированные URL
	}
	var b strings.Builder
	b.WriteString(strings.ToLower(u.Scheme))
	b.WriteString("://")
	if u.User != nil {
		b.WriteString(u.User.String())
		b.WriteString("@")
	}
	host := strings.ToLower(u.Hostname())
	if strings.Contains(host, ":") {
		// IPv6-хост требует скобок.
		host = "[" + host + "]"
	}
	b.WriteString(host)
	if port := u.Port(); port != "" && !isDefaultPort(u.Scheme, port) {
		b.WriteString(":")
		b.WriteString(port)
	}
	path := u.Path
	if path == "" {
		path = "/"
	}
	b.WriteString(path)
	if u.RawQuery != "" {
		b.WriteString("?")
		b.WriteString(u.RawQuery)
	}
	if u.Fragment != "" {
		b.WriteString("#")
		b.WriteString(u.Fragment)
	}
	return b.String()
}

func isDefaultPort(scheme, port string) bool {
	return (scheme == "http" && port == "80") || (scheme == "https" && port == "443")
}
