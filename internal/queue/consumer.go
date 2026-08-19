package queue

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"

	"secure-share/internal/storage"
)

// CleanupHandler инкапсулирует зависимости, нужные для реальной обработки
// cleanup-сообщений — не завязан на то, кто его вызывает (горутина или отдельный процесс).
type CleanupHandler struct {
	mq    *RabbitMQ
	pg    *storage.PostgresStorage
	minio *storage.MinioStorage
}

func NewCleanupHandler(mq *RabbitMQ, pg *storage.PostgresStorage, minio *storage.MinioStorage) *CleanupHandler {
	return &CleanupHandler{mq: mq, pg: pg, minio: minio}
}

// Run запускает бесконечный цикл чтения очереди file.cleanup.
// Блокирующая функция — предполагается запуск в отдельной горутине.
// Завершается, когда ctx отменяется (например, при graceful shutdown).
func (h *CleanupHandler) Run(ctx context.Context) error {
	// Fair dispatch: не забирать больше одного сообщения, пока предыдущее не подтверждено.
	if err := h.mq.ch.Qos(1, 0, false); err != nil {
		return err
	}

	deliveries, err := h.mq.ch.Consume(
		CleanupQueue,
		"",    // consumer tag — пустой, RabbitMQ сгенерирует сам
		false, // auto-ack — false, подтверждаем вручную
		false, // exclusive
		false, // no-local (не используется брокером, для совместимости с AMQP 0-9-1)
		false, // no-wait
		nil,
	)
	if err != nil {
		return err
	}

	slog.Info("cleanup consumer started")

	for {
		select {
		case <-ctx.Done():
			slog.Info("cleanup consumer stopping")
			return nil

		case delivery, ok := <-deliveries:
			if !ok {
				// Канал закрылся — например, разорвалось соединение с RabbitMQ.
				slog.Warn("cleanup consumer channel closed")
				return errors.New("delivery channel closed")
			}
			h.handleDelivery(ctx, delivery)
		}
	}
}

// handleDelivery обрабатывает одно сообщение. Никогда не паникует наружу —
// любая ошибка логируется, сообщение всё равно подтверждается (ack),
// чтобы не застревать в бесконечном retry на "плохом" сообщении.
func (h *CleanupHandler) handleDelivery(ctx context.Context, d amqp.Delivery) {
	var msg CleanupMessage
	if err := json.Unmarshal(d.Body, &msg); err != nil {
		slog.Error("failed to unmarshal cleanup message", "error", err)
		_ = d.Ack(false) // сообщение битое, повторная обработка не поможет — подтверждаем и выбрасываем
		return
	}

	if err := h.cleanupFile(ctx, msg.FileID); err != nil {
		slog.Error("cleanup failed", "error", err, "file_id", msg.FileID)
		// Не удалось (например, MinIO временно недоступен) — nack с requeue=true,
		// чтобы RabbitMQ вернул сообщение в очередь и попробовал ещё раз позже.
		_ = d.Nack(false, true)
		return
	}

	_ = d.Ack(false)
}

// cleanupFile выполняет реальное удаление файла: MinIO + пометка в Postgres.
// Идемпотентна — если файл уже удалён (например, юзер сам скачал его раньше,
// исчерпав лимит), просто ничего не делает и возвращает nil, а не ошибку.
func (h *CleanupHandler) cleanupFile(ctx context.Context, fileID uuid.UUID) error {
	f, err := h.pg.GetFile(ctx, fileID)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			// Файл вообще не найден в БД — ничего страшного, нечего удалять.
			slog.Info("cleanup: file not found, skipping", "file_id", fileID)
			return nil
		}
		return err
	}

	if f.Deleted {
		// Уже удалён раньше (например, через Download при исчерпании лимита скачиваний).
		// Это нормальный сценарий — не ошибка, а ожидаемое поведение идемпотентности.
		slog.Info("cleanup: file already deleted, skipping", "file_id", fileID)
		return nil
	}

	if err := h.minio.Delete(ctx, f.StorageKey); err != nil {
		return err
	}

	if err := h.pg.MarkDeleted(ctx, fileID); err != nil {
		return err
	}

	slog.Info("cleanup: file deleted", "file_id", fileID)
	return nil
}
