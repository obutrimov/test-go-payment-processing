package main

import (
	"context"
	"time"
)

// runWebhookLoop — цикл диспетчера вебхуков (эталон, спецификация
// §8): каждые WEBHOOK_DISPATCH_POLL_INTERVAL_SECONDS —
// dispatcher.Dispatch (батч WEBHOOK_DISPATCH_BATCH_SIZE, bounded
// worker pool внутри). Ошибка итерации логируется, цикл живёт.
func (a *app) runWebhookLoop(ctx context.Context) error {
	ticker := time.NewTicker(a.cfg.WebhookDispatchPollInterval)
	defer ticker.Stop()

	for {
		if err := a.dispatcher.Dispatch(ctx); err != nil {
			if ctx.Err() == nil {
				a.log.Error("An error occurred during webhook dispatch", "error", err)
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}
