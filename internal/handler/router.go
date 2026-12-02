// Package handler — HTTP-хендлеры REST API (спецификация §4, §14.1):
// POST/GET /api/v1/payments под middleware авторизации X-API-Key и
// GET /health без авторизации (проверка доступности БД).
//
// Слой зависит только от service.PaymentService и интерфейса Pinger:
// конкретная реализация хранилища и пул pgx (Ping) подключаются на
// уровне main-команды. Формат ошибок повторяет эталон: simple-detail
// {"detail": "..."} и 422 {"detail": [{"loc","msg","type"}, ...]}.
// Content-Type ответов — application/json, timestamps — UTC в форме
// меток pydantic (суффикс Z, 6 знаков микросекунд при их наличии),
// статусы — lowercase. Эндпоинты не пишут событийных логов, как в
// эталоне; логируется только неожиданная серверная ошибка (500) —
// аналог traceback-лога uvicorn.
package handler

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"strings"

	"payment-processing/internal/service"
)

// api — набор HTTP-хендлеров REST API.
type api struct {
	apiKey   string
	payments *service.PaymentService
	pinger   Pinger
	log      *slog.Logger
}

// NewRouter собирает http.Handler на ServeMux (Go 1.22+): маршруты
// POST /api/v1/payments и GET /api/v1/payments/{id} идут через
// middleware авторизации X-API-Key, GET /health — без авторизации.
// Обёртка guard над mux даёт паритет со Starlette: trailing slash —
// 307 на канонический путь, неизвестные пути — JSON 404, известные пути
// с чужим методом — JSON 405 (текстовые ответы дефолтного mux в клиент
// не попадают).
func NewRouter(apiKey string, payments *service.PaymentService, pinger Pinger, log *slog.Logger) http.Handler {
	a := &api{apiKey: apiKey, payments: payments, pinger: pinger, log: log}

	mux := http.NewServeMux()
	mux.Handle("POST /api/v1/payments", a.requireAPIKey(http.HandlerFunc(a.createPayment)))
	mux.Handle("GET /api/v1/payments/{id}", a.requireAPIKey(http.HandlerFunc(a.getPayment)))
	mux.Handle("GET /health", http.HandlerFunc(a.health))
	return a.guard(newProbeMux(), mux)
}

// newProbeMux — тень основного mux с теми же маршрутами и no-op
// хендлерами: проверка существования маршрута по методу+пути без
// побочных эффектов (без БД, логов и авторизации).
func newProbeMux() *http.ServeMux {
	noop := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	mux := http.NewServeMux()
	mux.Handle("POST /api/v1/payments", noop)
	mux.Handle("GET /api/v1/payments/{id}", noop)
	mux.Handle("GET /health", noop)
	return mux
}

// guard — обёртка поверх основного mux (семантика redirect_slashes
// Starlette): путь с завершающим «/» — 307 на канонический путь, если
// для метода запроса маршрут существует; неизвестный путь —
// {"detail":"Not Found"}; известный путь с чужим методом —
// {"detail":"Method Not Allowed"}.
func (a *api) guard(probe *http.ServeMux, mux http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		if p != "/" && strings.HasSuffix(p, "/") {
			canon := strings.TrimSuffix(p, "/")
			if probeMatch(probe, r.Method, canon) == 0 {
				// Канонический путь с сохранением query и fragment,
				// как redirect_url в Starlette.
				loc := canon
				if r.URL.RawQuery != "" {
					loc += "?" + r.URL.RawQuery
				}
				if r.URL.Fragment != "" {
					loc += "#" + r.URL.Fragment
				}
				w.Header().Set("Location", loc)
				w.WriteHeader(http.StatusTemporaryRedirect)
				return
			}
		}
		switch probeMatch(probe, r.Method, p) {
		case 0:
			mux.ServeHTTP(w, r)
		case http.StatusMethodNotAllowed:
			writeDetail(w, http.StatusMethodNotAllowed, "Method Not Allowed")
		default:
			writeDetail(w, http.StatusNotFound, "Not Found")
		}
	})
}

// probeMatch — результат поиска маршрута в теневом mux: 0 — найден
// (no-op хендлер выполнен без записи статуса), иначе статус mux
// (404 — путь неизвестен, 405 — путь совпал с маршрутом другого
// метода).
func probeMatch(probe *http.ServeMux, method, path string) int {
	req, err := http.NewRequest(method, path, nil)
	if err != nil {
		return http.StatusNotFound
	}
	rec := &probeRecorder{}
	probe.ServeHTTP(rec, req)
	return rec.status
}

// probeRecorder — заглушка http.ResponseWriter для теневой пробы:
// фиксирует статус, записанный mux; 0 — маршрут найден (no-op хендлер
// статус не пишет). Тело и заголовки нигде не записываются.
type probeRecorder struct {
	header http.Header
	status int
}

func (p *probeRecorder) Header() http.Header {
	if p.header == nil {
		p.header = make(http.Header)
	}
	return p.header
}

func (p *probeRecorder) Write(_ []byte) (int, error) { return 0, nil }

func (p *probeRecorder) WriteHeader(code int) {
	if p.status == 0 {
		p.status = code
	}
}

// writeJSON сериализует v в JSON (json.Marshal — без завершающего
// \n, в отличие от json.Encoder) с Content-Type application/json.
// Ошибка записи (обрыв соединения) игнорируется: клиент уже не получит
// ответа.
func writeJSON(w http.ResponseWriter, status int, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		// Текущие типы ответов (строки/метки/сlices) не могут дать
		// ошибку; теоретический случай — 500 без тела.
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(b)
}

// writeDetail — ответ с текстовым detail: {"detail": "..."} (формат
// ошибок FastAPI из эталона).
func writeDetail(w http.ResponseWriter, status int, detail string) {
	writeJSON(w, status, struct {
		Detail string `json:"detail"`
	}{detail})
}

// validationDetailItem — элемент массива detail в ответе 422. Loc —
// []any: у json_invalid позиция ошибки передаётся числом (FastAPI:
// ["body", 1]), в остальных случаях — строки.
type validationDetailItem struct {
	Loc  []any  `json:"loc"`
	Msg  string `json:"msg"`
	Type string `json:"type"`
}

// validationLoc — сериализуемая форма loc: у json_invalid последний
// элемент (позиция декодера), если парсится как int, — числом, как в
// FastAPI; иначе — строками.
func validationLoc(fe service.FieldError) []any {
	loc := make([]any, len(fe.Loc))
	for i, s := range fe.Loc {
		loc[i] = s
	}
	if fe.Type == "json_invalid" && len(fe.Loc) > 0 {
		if n, err := strconv.Atoi(fe.Loc[len(fe.Loc)-1]); err == nil {
			loc[len(loc)-1] = n
		}
	}
	return loc
}

// writeValidationError — ответ 422 с массивом нарушений валидации:
// {"detail": [{"loc": [...], "msg": "...", "type": "..."}, ...]}.
func writeValidationError(w http.ResponseWriter, ve *service.ValidationError) {
	items := make([]validationDetailItem, 0, len(ve.Errors))
	for _, fe := range ve.Errors {
		items = append(items, validationDetailItem{Loc: validationLoc(fe), Msg: fe.Msg, Type: fe.Type})
	}
	writeJSON(w, http.StatusUnprocessableEntity, struct {
		Detail []validationDetailItem `json:"detail"`
	}{items})
}
