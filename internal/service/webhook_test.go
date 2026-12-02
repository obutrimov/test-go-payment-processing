package service

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"payment-processing/internal/domain"
)

// webhookRepoFake — fake-реализация repository.WebhookDeliveryRepository.
// Счётчики — через sync/atomic (тест гоняется с -race), списки ID и
// последний limit — под мутексом.
type webhookRepoFake struct {
	mu        sync.Mutex
	due       []domain.WebhookDelivery
	fetchErr  error
	lastLimit int
	sentIDs   []uuid.UUID
	failedIDs []uuid.UUID
	sent      atomic.Int64
	failed    atomic.Int64
}

func (f *webhookRepoFake) FetchDue(ctx context.Context, limit int) ([]domain.WebhookDelivery, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastLimit = limit
	if f.fetchErr != nil {
		return nil, f.fetchErr
	}
	return f.due, nil
}

func (f *webhookRepoFake) MarkSent(ctx context.Context, id uuid.UUID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sentIDs = append(f.sentIDs, id)
	f.sent.Add(1)
	return nil
}

func (f *webhookRepoFake) RecordFailure(ctx context.Context, id uuid.UUID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failedIDs = append(f.failedIDs, id)
	f.failed.Add(1)
	return nil
}

func (f *webhookRepoFake) sentIDsSnapshot() []uuid.UUID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]uuid.UUID(nil), f.sentIDs...)
}

func (f *webhookRepoFake) failedIDsSnapshot() []uuid.UUID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]uuid.UUID(nil), f.failedIDs...)
}

func containsUUID(ids []uuid.UUID, id uuid.UUID) bool {
	for _, got := range ids {
		if got == id {
			return true
		}
	}
	return false
}

// waitUntil ждёт условие с предохранителем от дедлока: в happy-path
// реальных задержек нет, таймер — только на случай зависшего теста.
func waitUntil(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	ch := make(chan struct{})
	go func() {
		for !cond() {
			runtime.Gosched()
		}
		close(ch)
	}()
	select {
	case <-ch:
	case <-time.After(timeout):
		t.Fatalf("условие не выполнилось за %s", timeout)
	}
}

func newTestDispatcher(repo *webhookRepoFake, batchSize, concurrency int) *WebhookDispatcher {
	return NewWebhookDispatcher(repo, batchSize, concurrency, 30*time.Second, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

type httpRequest struct {
	path        string
	contentType string
	body        []byte
}

// testServer — общий mux: /ok — 200, /fail — 500, /reset — обрыв
// соединения до ответа, /redirect — 302 на /ok, /block — держит
// запрос, пока жив ctx или не закрыт blockRelease. blockInFlight —
// счётчик запросов в /block (для тестов отмены ctx).
func testServer(t *testing.T, requests *[]httpRequest, requestsMu *sync.Mutex, blockInFlight *int64, blockRelease <-chan struct{}) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/ok", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		requestsMu.Lock()
		*requests = append(*requests, httpRequest{path: r.URL.Path, contentType: r.Header.Get("Content-Type"), body: body})
		requestsMu.Unlock()
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/fail", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"detail":"emulated"}`))
	})
	mux.HandleFunc("/reset", func(w http.ResponseWriter, _ *http.Request) {
		hj, ok := w.(http.Hijacker)
		if !ok {
			t.Error("Hijacker недоступен в httptest")
			return
		}
		c, _, _ := hj.Hijack()
		// Обрыв соединения до ответа: client.Do вернёт network error.
		// (Псевдо-ответ 200 не подойдёт: deliver считает любой 2xx
		// успехом, как требует спецификация §8.)
		_ = c.Close()
	})
	mux.HandleFunc("/redirect", func(w http.ResponseWriter, r *http.Request) {
		requestsMu.Lock()
		*requests = append(*requests, httpRequest{path: r.URL.Path, contentType: r.Header.Get("Content-Type")})
		requestsMu.Unlock()
		http.Redirect(w, r, "/ok", http.StatusFound)
	})
	mux.HandleFunc("/block", func(w http.ResponseWriter, r *http.Request) {
		if blockInFlight != nil {
			atomic.AddInt64(blockInFlight, 1)
			defer atomic.AddInt64(blockInFlight, -1)
		}
		// Ожидание и ctx, и release: после отмены ctx соединение может
		// не закрыться со стороны клиента, и srv.Close() в cleanup
		// зависнет, если обработчик упрётся только в r.Context().
		select {
		case <-r.Context().Done():
		case <-blockRelease:
		}
		w.WriteHeader(http.StatusOK)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func delivery(id, url string) domain.WebhookDelivery {
	return domain.WebhookDelivery{
		ID:        uuid.MustParse(id),
		PaymentID: uuid.MustParse("44444444-4444-4444-4444-444444444444"),
		URL:       url,
		Payload:   []byte(`{"payment_id":"44444444-4444-4444-4444-444444444444","status":"succeeded","updated_at":"2026-11-15T00:00:00Z"}`),
		Status:    domain.DeliveryStatusPending,
	}
}

func TestWebhookDispatch2xx(t *testing.T) {
	const id = "55555555-5555-5555-5555-555555555555"
	var requestsMu sync.Mutex
	var requests []httpRequest
	srv := testServer(t, &requests, &requestsMu, nil, nil)
	payload := []byte(`{"payment_id":"44444444-4444-4444-4444-444444444444","status":"succeeded"}`)
	repo := &webhookRepoFake{due: []domain.WebhookDelivery{
		{ID: uuid.MustParse(id), PaymentID: uuid.MustParse("44444444-4444-4444-4444-444444444444"), URL: srv.URL + "/ok", Payload: payload, Status: domain.DeliveryStatusPending},
	}}
	d := newTestDispatcher(repo, 10, 4)

	if err := d.Dispatch(context.Background()); err != nil {
		t.Fatalf("Dispatch вернул ошибку: %v", err)
	}
	if repo.sent.Load() != 1 || repo.failed.Load() != 0 {
		t.Fatalf("sent=%d failed=%d, ожидаю 1/0", repo.sent.Load(), repo.failed.Load())
	}
	if !containsUUID(repo.sentIDsSnapshot(), uuid.MustParse(id)) {
		t.Errorf("MarkSent не вызван для %s", id)
	}
	if repo.lastLimit != 10 {
		t.Errorf("FetchDue limit = %d, ожидаю batchSize=10", repo.lastLimit)
	}
	requestsMu.Lock()
	defer requestsMu.Unlock()
	if len(requests) != 1 || requests[0].contentType != "application/json" {
		t.Fatalf("запросы = %+v, ожидаю один POST с Content-Type application/json", requests)
	}
	if string(requests[0].body) != string(payload) {
		t.Errorf("тело запроса = %s, ожидаю payload доставки", requests[0].body)
	}
}

func TestWebhookDispatchEmptyBatch(t *testing.T) {
	repo := &webhookRepoFake{}
	d := newTestDispatcher(repo, 10, 4)

	if err := d.Dispatch(context.Background()); err != nil {
		t.Fatalf("Dispatch вернул ошибку: %v", err)
	}
	if repo.sent.Load() != 0 || repo.failed.Load() != 0 {
		t.Fatalf("sent=%d failed=%d, ожидаю 0/0", repo.sent.Load(), repo.failed.Load())
	}
}

func TestWebhookDispatchNon2xx(t *testing.T) {
	const id = "66666666-6666-6666-6666-666666666666"
	var requestsMu sync.Mutex
	var requests []httpRequest
	srv := testServer(t, &requests, &requestsMu, nil, nil)
	repo := &webhookRepoFake{due: []domain.WebhookDelivery{delivery(id, srv.URL+"/fail")}}
	d := newTestDispatcher(repo, 10, 4)

	// Не-2xx — не ошибка Dispatch: исход зафиксирован RecordFailure.
	if err := d.Dispatch(context.Background()); err != nil {
		t.Fatalf("Dispatch вернул ошибку: %v", err)
	}
	if repo.sent.Load() != 0 || repo.failed.Load() != 1 {
		t.Fatalf("sent=%d failed=%d, ожидаю 0/1", repo.sent.Load(), repo.failed.Load())
	}
	if !containsUUID(repo.failedIDsSnapshot(), uuid.MustParse(id)) {
		t.Errorf("RecordFailure не вызван для %s", id)
	}
}

func TestWebhookDispatchRedirect(t *testing.T) {
	const id = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
	var requestsMu sync.Mutex
	var requests []httpRequest
	srv := testServer(t, &requests, &requestsMu, nil, nil)
	repo := &webhookRepoFake{due: []domain.WebhookDelivery{delivery(id, srv.URL+"/redirect")}}
	d := newTestDispatcher(repo, 10, 4)

	if err := d.Dispatch(context.Background()); err != nil {
		t.Fatalf("Dispatch вернул ошибку: %v", err)
	}
	// 3xx — не 2xx: редирект не следуется, доставка неудачна.
	if repo.sent.Load() != 0 || repo.failed.Load() != 1 {
		t.Fatalf("sent=%d failed=%d, ожидаю 0/1", repo.sent.Load(), repo.failed.Load())
	}
	if !containsUUID(repo.failedIDsSnapshot(), uuid.MustParse(id)) {
		t.Errorf("RecordFailure не вызван для %s", id)
	}
	requestsMu.Lock()
	defer requestsMu.Unlock()
	// Единственный запрос — в /redirect: Location не последован.
	if len(requests) != 1 || requests[0].path != "/redirect" {
		t.Errorf("запросы = %+v, ожидаю единственный запрос в /redirect", requests)
	}
}

func TestWebhookDispatchNetworkError(t *testing.T) {
	const id = "77777777-7777-7777-7777-777777777777"
	var requestsMu sync.Mutex
	var requests []httpRequest
	srv := testServer(t, &requests, &requestsMu, nil, nil)
	repo := &webhookRepoFake{due: []domain.WebhookDelivery{delivery(id, srv.URL+"/reset")}}
	d := newTestDispatcher(repo, 10, 4)

	if err := d.Dispatch(context.Background()); err != nil {
		t.Fatalf("Dispatch вернул ошибку: %v", err)
	}
	if repo.sent.Load() != 0 || repo.failed.Load() != 1 {
		t.Fatalf("sent=%d failed=%d, ожидаю 0/1", repo.sent.Load(), repo.failed.Load())
	}
	if !containsUUID(repo.failedIDsSnapshot(), uuid.MustParse(id)) {
		t.Errorf("RecordFailure не вызван для %s", id)
	}
}

func TestWebhookDispatchMixedBatch(t *testing.T) {
	const okID = "88888888-8888-8888-8888-888888888888"
	const failID = "88888888-8888-8888-8888-888888888889"
	const resetID = "88888888-8888-8888-8888-88888888888a"
	var requestsMu sync.Mutex
	var requests []httpRequest
	srv := testServer(t, &requests, &requestsMu, nil, nil)
	repo := &webhookRepoFake{due: []domain.WebhookDelivery{
		delivery(okID, srv.URL+"/ok"),
		delivery(failID, srv.URL+"/fail"),
		delivery(resetID, srv.URL+"/reset"),
	}}
	d := newTestDispatcher(repo, 10, 4)

	if err := d.Dispatch(context.Background()); err != nil {
		t.Fatalf("Dispatch вернул ошибку: %v", err)
	}
	if repo.sent.Load() != 1 || repo.failed.Load() != 2 {
		t.Fatalf("sent=%d failed=%d, ожидаю 1/2", repo.sent.Load(), repo.failed.Load())
	}
	sent := repo.sentIDsSnapshot()
	failed := repo.failedIDsSnapshot()
	if len(sent) != 1 || !containsUUID(sent, uuid.MustParse(okID)) {
		t.Errorf("MarkSent = %v, ожидаю только %s", sent, okID)
	}
	if len(failed) != 2 || !containsUUID(failed, uuid.MustParse(failID)) || !containsUUID(failed, uuid.MustParse(resetID)) {
		t.Errorf("RecordFailure = %v, ожидаю %s и %s", failed, failID, resetID)
	}
}

func TestWebhookDispatchFetchError(t *testing.T) {
	cause := errors.New("fetch boom")
	repo := &webhookRepoFake{fetchErr: cause}
	d := newTestDispatcher(repo, 10, 4)

	err := d.Dispatch(context.Background())
	if !errors.Is(err, cause) {
		t.Fatalf("ошибка = %v, ожидаю обёрнутую %v", err, cause)
	}
}

func TestWebhookDispatchContextCancelled(t *testing.T) {
	t.Run("ctx отменён до Dispatch — ошибка FetchDue", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		repo := &webhookRepoFake{}
		d := newTestDispatcher(repo, 10, 4)

		err := d.Dispatch(ctx)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("ошибка = %v, ожидаю context.Canceled", err)
		}
	})

	t.Run("ctx отменён во время доставки — воркеры drain-ятся, ошибка ctx", func(t *testing.T) {
		const idA = "99999999-9999-9999-9999-999999999999"
		const idB = "99999999-9999-9999-9999-99999999999a"
		var requestsMu sync.Mutex
		var requests []httpRequest
		var blockInFlight int64
		blockRelease := make(chan struct{})
		srv := testServer(t, &requests, &requestsMu, &blockInFlight, blockRelease)
		repo := &webhookRepoFake{due: []domain.WebhookDelivery{
			delivery(idA, srv.URL+"/block"),
			delivery(idB, srv.URL+"/block"),
		}}
		d := newTestDispatcher(repo, 10, 4)

		ctx, cancel := context.WithCancel(context.Background())
		// /block держит HTTP-запрос, пока ctx жив: ждём, что оба
		// воркера встали в запрос, и отменяем.
		done := make(chan error, 1)
		go func() { done <- d.Dispatch(ctx) }()
		waitUntil(t, 10*time.Second, func() bool { return atomic.LoadInt64(&blockInFlight) >= 2 })
		cancel()
		err := <-done

		if !errors.Is(err, context.Canceled) {
			t.Fatalf("ошибка = %v, ожидаю context.Canceled", err)
		}
		// Освобождаем обработчики /block до cleanup, чтобы srv.Close()
		// не ждал их: соединение может не закрыться после отмены ctx.
		close(blockRelease)
		waitUntil(t, 10*time.Second, func() bool { return atomic.LoadInt64(&blockInFlight) == 0 })
	})
}

func TestWebhookDispatchPanicInDeliver(t *testing.T) {
	const panicID = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	const okID = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaab"
	var requestsMu sync.Mutex
	var requests []httpRequest
	srv := testServer(t, &requests, &requestsMu, nil, nil)
	repo := &webhookRepoFake{due: []domain.WebhookDelivery{
		delivery(panicID, srv.URL+"/ok"),
		delivery(okID, srv.URL+"/ok"),
	}}
	d := newTestDispatcher(repo, 10, 2)

	// Подмена deliver: паника только для panicID, остальное — обычная
	// доставка. Паника одной доставки не должна вешать wg.Wait и не
	// должна ронять процесс; следующая доставка должна выполниться.
	var calls int64
	d.deliverFn = func(ctx context.Context, dl domain.WebhookDelivery) error {
		atomic.AddInt64(&calls, 1)
		if dl.ID == uuid.MustParse(panicID) {
			panic("emulated deliver panic")
		}
		return repo.MarkSent(ctx, dl.ID)
	}

	done := make(chan error, 1)
	go func() { done <- d.Dispatch(context.Background()) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Dispatch вернул ошибку: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Dispatch не завершился: паника доставки повесила wg.Wait")
	}

	if got := atomic.LoadInt64(&calls); got != 2 {
		t.Fatalf("deliver вызван %d раз, ожидаю 2 (паникующая и обычная доставки)", got)
	}
	if repo.sent.Load() != 1 {
		t.Fatalf("sent = %d, ожидаю 1 (только обычная доставка)", repo.sent.Load())
	}
	if !containsUUID(repo.sentIDsSnapshot(), uuid.MustParse(okID)) {
		t.Error("обычная доставка не зафиксирована MarkSent после паники соседней")
	}
}

func TestWebhookDispatchConcurrency(t *testing.T) {
	const workers = 4
	const total = 8

	// Барьер: воркеры проходят обработчик только после close(release),
	// поэтому до этого момента гарантированно 4 запроса в полёте.
	var (
		mu       sync.Mutex
		inFlight int
		peak     int
		release  = make(chan struct{})
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		inFlight++
		if inFlight > peak {
			peak = inFlight
		}
		mu.Unlock()
		<-release
		mu.Lock()
		inFlight--
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	due := make([]domain.WebhookDelivery, 0, total)
	ids := make([]uuid.UUID, 0, total)
	for i := 0; i < total; i++ {
		id := uuid.New()
		ids = append(ids, id)
		due = append(due, delivery(id.String(), srv.URL))
	}
	repo := &webhookRepoFake{due: due}
	d := newTestDispatcher(repo, 10, workers)

	done := make(chan error, 1)
	go func() { done <- d.Dispatch(context.Background()) }()

	waitUntil(t, 10*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return inFlight >= workers
	})
	close(release)

	if err := <-done; err != nil {
		t.Fatalf("Dispatch вернул ошибку: %v", err)
	}
	if repo.sent.Load() != int64(total) || repo.failed.Load() != 0 {
		t.Fatalf("sent=%d failed=%d, ожидаю %d/0", repo.sent.Load(), repo.failed.Load(), total)
	}
	for _, id := range ids {
		if !containsUUID(repo.sentIDsSnapshot(), id) {
			t.Errorf("MarkSent не вызван для %s", id)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if peak != workers {
		t.Errorf("пиковая конкурентность = %d, ожидаю %d одновременных запросов", peak, workers)
	}
}
