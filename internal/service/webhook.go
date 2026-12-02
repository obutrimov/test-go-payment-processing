package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"payment-processing/internal/domain"
	"payment-processing/internal/repository"
)

// WebhookDispatcher — один цикл доставки вебхуков (relay, спецификация
// §8/§14.4): выбирает просроченные доставки и доставляет их bounded
// worker pool'ом (канал задач + N воркеров), фиксируя исход — MarkSent
// или RecordFailure. Ошибки изолированы по доставке и агрегируются в
// errors.Join. Гарантия доставки — at-least-once: успех HTTP без
// зафиксированного MarkSent повторится в следующем цикле.
type WebhookDispatcher struct {
	repo        repository.WebhookDeliveryRepository
	client      *http.Client
	batchSize   int
	concurrency int
	log         *slog.Logger

	// deliverFn — функция одной доставки; поле, чтобы тесты могли
	// подменить её (например, паникующей deliver).
	deliverFn func(ctx context.Context, dl domain.WebhookDelivery) error
}

// NewWebhookDispatcher возвращает диспетчер. batchSize —
// WEBHOOK_DISPATCH_BATCH_SIZE, concurrency — WEBHOOK_DISPATCH_CONCURRENCY
// (меньше 1 заменяется на 1), httpTimeout — WEBHOOK_HTTP_TIMEOUT_SECONDS.
func NewWebhookDispatcher(repo repository.WebhookDeliveryRepository, batchSize, concurrency int, httpTimeout time.Duration, log *slog.Logger) *WebhookDispatcher {
	if concurrency < 1 {
		concurrency = 1
	}
	// Отдельный Transport: по умолчанию MaxIdleConnsPerHost = 2, и при
	// параллельных доставках в один адрес соединения постоянно
	// закрываются и пересоздаются. Держим запас под параллелизм воркеров.
	transport := &http.Transport{
		MaxIdleConns:        100,
		MaxIdleConnsPerHost: max(concurrency, 8),
		IdleConnTimeout:     90 * time.Second,
	}
	d := &WebhookDispatcher{
		repo: repo,
		client: &http.Client{
			Timeout:   httpTimeout,
			Transport: transport,
			// Редиректы не следуются (эталон: httpx
			// follow_redirects=False): 3xx-ответ — неудачная доставка,
			// RecordFailure.
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		batchSize:   batchSize,
		concurrency: concurrency,
		log:         log,
	}
	d.deliverFn = d.deliver
	return d
}

// Dispatch — один цикл: FetchDue(batchSize) и доставка каждой доставки
// HTTP POST'ом (payload как тело, Content-Type: application/json,
// таймаут — httpTimeout из конструктора; редиректы не следуются). 2xx —
// MarkSent, не-2xx (включая 3xx) или сетевая ошибка — RecordFailure;
// обе операции — отдельные короткие транзакции по PK, безопасно
// конкурентно.
//
// Ошибка возврата — сбой FetchDue или агрегат (errors.Join) критических
// ошибок: несовместимый URL доставки, неудавшиеся MarkSent/RecordFailure,
// отмена ctx. Сама неуспешная доставка (не-2xx/сеть) ошибкой не
// является — она зафиксирована RecordFailure и повторится позже.
//
// Остановка по ctx: канал задач закрывается, воркеры завершают
// in-flight доставки (HTTP-запрос и запись БД получают тот же ctx) и
// drain завершается WaitGroup'ом. Паника одной доставки отлавливается
// в воркере (recover + лог) и не роняет процесс и не вешает drain.
func (d *WebhookDispatcher) Dispatch(ctx context.Context) error {
	deliveries, err := d.repo.FetchDue(ctx, d.batchSize)
	if err != nil {
		return fmt.Errorf("webhook dispatch: fetch due: %w", err)
	}
	if len(deliveries) == 0 {
		return nil
	}

	jobs := make(chan domain.WebhookDelivery)
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)
	record := func(err error) {
		mu.Lock()
		errs = append(errs, err)
		mu.Unlock()
	}

	for i := 0; i < d.concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for dl := range jobs {
				// Паника одной доставки (баг стека) не должна ронять
				// процесс и вешать wg.Wait: recover, лог, следующая.
				func() {
					defer func() {
						if p := recover(); p != nil {
							d.log.Error("Webhook delivery panicked, continuing",
								"delivery_id", dl.ID, "panic", p)
						}
					}()
					if err := d.deliverFn(ctx, dl); err != nil {
						record(err)
					}
				}()
			}
		}()
	}

dispatch:
	for _, dl := range deliveries {
		select {
		case jobs <- dl:
		case <-ctx.Done():
			break dispatch
		}
	}
	close(jobs)
	wg.Wait()
	// Все воркеры завершились (wg.Wait синхронизирован с wg.Done),
	// ошибки никто не добавляет — читать без лока безопасно.

	all := make([]error, 0, len(errs)+1)
	if ctxErr := ctx.Err(); ctxErr != nil {
		all = append(all, ctxErr)
	}
	return errors.Join(append(all, errs...)...)
}

// deliver — одна доставка: HTTP POST и фиксация исхода. Ошибка
// возвращается только при критическом сбое (несовместимый URL,
// неудавшиеся MarkSent/RecordFailure); не-2xx и сетевые ошибки
// отрабатываются RecordFailure и наверх не поднимаются.
func (d *WebhookDispatcher) deliver(ctx context.Context, dl domain.WebhookDelivery) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, dl.URL, bytes.NewReader(dl.Payload))
	if err != nil {
		return fmt.Errorf("webhook deliver %s: build request: %w", dl.ID, err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := d.client.Do(req)
	if err != nil {
		return d.markFailure(ctx, dl, err)
	}
	defer resp.Body.Close()
	// Дренаж тела: соединение возвращается в пул переиспользуемым.
	_, _ = io.Copy(io.Discard, resp.Body)

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		if err := d.repo.MarkSent(ctx, dl.ID); err != nil {
			return fmt.Errorf("webhook deliver %s: mark sent: %w", dl.ID, err)
		}
		d.log.Info("Webhook sent", "delivery_id", dl.ID, "url", dl.URL)
		return nil
	}
	return d.markFailure(ctx, dl, fmt.Errorf("unexpected status %s", resp.Status))
}

// markFailure — warning-лог как в эталоне и фиксация неудачной
// попытки: RecordFailure (attempts+1, backoff, при исчерпании лимита —
// status=FAILED в хранилище). Ошибка RecordFailure возвращается
// наверх как критическая.
func (d *WebhookDispatcher) markFailure(ctx context.Context, dl domain.WebhookDelivery, cause error) error {
	d.log.Warn("Webhook delivery failed, scheduling retry",
		"delivery_id", dl.ID, "url", dl.URL, "attempts", dl.Attempts+1, "error", cause)
	if err := d.repo.RecordFailure(ctx, dl.ID); err != nil {
		return fmt.Errorf("webhook deliver %s: record failure: %w (cause: %v)", dl.ID, err, cause)
	}
	return nil
}
