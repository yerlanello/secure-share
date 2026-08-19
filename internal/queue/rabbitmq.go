package queue

import (
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	// DelayedExchange — имя exchange с поддержкой отложенной доставки.
	DelayedExchange = "file_cleanup_delayed"

	// CleanupQueue — очередь, куда в итоге попадают сообщения на удаление.
	CleanupQueue = "file.cleanup"

	// CleanupRoutingKey — routing key, связывающий exchange и очередь.
	CleanupRoutingKey = "file.cleanup"
)

// RabbitMQ — обёртка над соединением и каналом для нашей задачи.
type RabbitMQ struct {
	conn *amqp.Connection
	ch   *amqp.Channel
}

// New устанавливает connection, открывает channel и объявляет
// delayed exchange + очередь + связку между ними (durable — переживают рестарт).
func New(url string) (*RabbitMQ, error) {
	conn, err := amqp.Dial(url)
	if err != nil {
		return nil, fmt.Errorf("dial rabbitmq: %w", err)
	}

	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("open channel: %w", err)
	}

	// Включаем publisher confirms — чтобы знать, что сообщение реально принято брокером.
	if err := ch.Confirm(false); err != nil {
		ch.Close()
		conn.Close()
		return nil, fmt.Errorf("enable confirm mode: %w", err)
	}

	// Объявляем delayed exchange. Тип "x-delayed-message" — из плагина.
	// Аргумент "x-delayed-type" говорит, как маршрутизировать ПОСЛЕ истечения задержки
	// (в нашем случае — как обычный direct exchange, по routing key).
	err = ch.ExchangeDeclare(
		DelayedExchange,
		"x-delayed-message",
		true,  // durable
		false, // auto-delete
		false, // internal
		false, // no-wait
		amqp.Table{"x-delayed-type": "direct"},
	)
	if err != nil {
		ch.Close()
		conn.Close()
		return nil, fmt.Errorf("declare delayed exchange: %w", err)
	}

	// Объявляем очередь, куда в итоге приходят сообщения.
	_, err = ch.QueueDeclare(
		CleanupQueue,
		true,  // durable — переживает рестарт RabbitMQ
		false, // auto-delete
		false, // exclusive
		false, // no-wait
		nil,
	)
	if err != nil {
		ch.Close()
		conn.Close()
		return nil, fmt.Errorf("declare cleanup queue: %w", err)
	}

	// Связываем exchange и очередь через routing key.
	err = ch.QueueBind(
		CleanupQueue,
		CleanupRoutingKey,
		DelayedExchange,
		false,
		nil,
	)
	if err != nil {
		ch.Close()
		conn.Close()
		return nil, fmt.Errorf("bind queue: %w", err)
	}

	return &RabbitMQ{conn: conn, ch: ch}, nil
}

// Close закрывает channel и connection.
func (r *RabbitMQ) Close() error {
	if err := r.ch.Close(); err != nil {
		return err
	}
	return r.conn.Close()
}
