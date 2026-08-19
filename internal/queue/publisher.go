package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
)

// CleanupMessage — тело сообщения, которое летит в очередь.
// JSON, чтобы было легко читать глазами в Management UI при дебаге.
type CleanupMessage struct {
	FileID uuid.UUID `json:"file_id"`
	Action string    `json:"action"`
}

// PublishCleanup публикует сообщение "удали файл fileID через delay".
// Используется delayed exchange — сообщение появится в очереди CleanupQueue
// не сразу, а через указанную задержку.
func (r *RabbitMQ) PublishCleanup(ctx context.Context, fileID uuid.UUID, delay time.Duration) error {
	msg := CleanupMessage{
		FileID: fileID,
		Action: "cleanup",
	}

	body, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("marshal cleanup message: %w", err)
	}

	delayMs := int(delay.Milliseconds())

	// PublishWithContext — публикация с ожиданием подтверждения от брокера (publisher confirms).
	confirmation, err := r.ch.PublishWithDeferredConfirmWithContext(
		ctx,
		DelayedExchange,   // exchange
		CleanupRoutingKey, // routing key
		false,             // mandatory
		false,             // immediate
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent, // сообщение переживёт рестарт RabbitMQ
			Body:         body,
			Headers: amqp.Table{
				"x-delay": delayMs, // ключевой заголовок для delayed exchange
			},
		},
	)
	if err != nil {
		return fmt.Errorf("publish cleanup message: %w", err)
	}

	// Ждём реального подтверждения от брокера, что сообщение принято и сохранено.
	ok, err := confirmation.WaitContext(ctx)
	if err != nil {
		return fmt.Errorf("wait publish confirmation: %w", err)
	}
	if !ok {
		return fmt.Errorf("broker did not confirm message for file %s", fileID)
	}

	return nil
}
