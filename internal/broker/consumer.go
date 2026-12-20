package broker

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"kpo4/internal/events"
)

func Consume(ctx context.Context, url, queue string, handle func(context.Context, events.Message) error) {
	reconnect(ctx, queue, url, func(_ *amqp.Connection, ch *amqp.Channel) error {
		if err := ch.Qos(1, 0, false); err != nil {
			return err
		}
		deliveries, err := ch.Consume(queue, "", false, false, false, false, nil)
		if err != nil {
			return err
		}
		for {
			select {
			case <-ctx.Done():
				return nil
			case delivery, ok := <-deliveries:
				if !ok {
					return closed(nil)
				}
				if err := process(ctx, delivery, handle); err != nil {
					return err
				}
			}
		}
	})
}

func process(parent context.Context, delivery amqp.Delivery, handle func(context.Context, events.Message) error) error {
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()

	err := handle(ctx, events.Message{ID: delivery.MessageId, Body: delivery.Body})
	switch {
	case err == nil:
		return delivery.Ack(false)
	case errors.Is(err, events.ErrInvalidMessage):
		log.Printf("reject message %q: %v", delivery.MessageId, err)
		return delivery.Reject(false)
	default:
		return fmt.Errorf("handle message %s: %w", delivery.MessageId, err)
	}
}
