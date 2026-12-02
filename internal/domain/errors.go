package domain

import "errors"

// Сентинель-ошибки домена. Обёртывать через %w, проверять через errors.Is.
var (
	// ErrPaymentNotFound — платёж не найден в БД.
	ErrPaymentNotFound = errors.New("payment not found")

	// ErrIdempotencyKeyTaken — платёж с таким Idempotency-Key уже создан.
	ErrIdempotencyKeyTaken = errors.New("idempotency key already taken")

	// ErrAlreadyCompleted — платёж уже в терминальном состоянии,
	// завершён параллельным запросом (дубль обработки).
	ErrAlreadyCompleted = errors.New("payment already completed")

	// ErrInvalidAmount — представление суммы не прошло валидацию
	// (формат, диапазон или число знаков после точки).
	ErrInvalidAmount = errors.New("invalid amount")

	// ErrInvalidCurrency — валюта вне набора RUB/USD/EUR.
	ErrInvalidCurrency = errors.New("invalid currency")

	// ErrInvalidPaymentStatus — статус вне набора PENDING/SUCCEEDED/FAILED.
	ErrInvalidPaymentStatus = errors.New("invalid payment status")

	// ErrInvalidDeliveryStatus — статус доставки вне набора PENDING/SENT/FAILED.
	ErrInvalidDeliveryStatus = errors.New("invalid delivery status")
)
