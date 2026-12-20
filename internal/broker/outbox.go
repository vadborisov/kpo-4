package broker

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
)

func PublishOutbox(ctx context.Context, pool *pgxpool.Pool, url string) {
	reconnect(ctx, "outbox", url, func(conn *amqp.Connection, ch *amqp.Channel) error {
		if err := ch.Confirm(false); err != nil {
			return err
		}
		returns := ch.NotifyReturn(make(chan amqp.Return, 1))
		shutdown := conn.NotifyClose(make(chan *amqp.Error, 1))
		for ctx.Err() == nil {
			published, err := publishNext(ctx, pool, ch, returns)
			if err != nil {
				return err
			}
			if !published {
				select {
				case <-ctx.Done():
					return nil
				case notice := <-shutdown:
					return closed(notice)
				case <-time.After(150 * time.Millisecond):
				}
			}
		}
		return nil
	})
}

func publishNext(parent context.Context, pool *pgxpool.Pool, ch *amqp.Channel, returns <-chan amqp.Return) (bool, error) {
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()

	tx, err := pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)

	var id, key string
	var body []byte
	err = tx.QueryRow(ctx, `
		SELECT id::text, routing_key, body
		FROM outbox
		WHERE published_at IS NULL
		ORDER BY created_at, id
		LIMIT 1
		FOR UPDATE SKIP LOCKED
	`).Scan(&id, &key, &body)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	confirmation, err := ch.PublishWithDeferredConfirmWithContext(ctx, exchange, key, true, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		MessageId:    id,
		Body:         body,
	})
	if err != nil {
		return false, err
	}
	ack, err := confirmation.WaitContext(ctx)
	if err != nil {
		return false, err
	}
	if !ack {
		return false, fmt.Errorf("RabbitMQ did not confirm outbox message %s", id)
	}
	select {
	case returned, ok := <-returns:
		if !ok {
			return false, closed(nil)
		}
		return false, fmt.Errorf("outbox message %s was returned: %s", id, returned.ReplyText)
	default:
	}
	if _, err := tx.Exec(ctx, "UPDATE outbox SET published_at = now() WHERE id = $1", id); err != nil {
		return false, err
	}
	return true, tx.Commit(ctx)
}
