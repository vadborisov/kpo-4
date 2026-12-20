package broker

import (
	"context"
	"fmt"
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"kpo4/internal/events"
)

const (
	exchange     = "vyshmarket.events"
	deadExchange = "vyshmarket.dead"
	Requests     = "payments.requests"
	Results      = "orders.results"
)

func declare(ch *amqp.Channel) error {
	for _, name := range []string{exchange, deadExchange} {
		if err := ch.ExchangeDeclare(name, "direct", true, false, false, false, nil); err != nil {
			return err
		}
	}
	for _, route := range []struct{ queue, key string }{
		{Requests, events.PaymentRequestedKey},
		{Results, events.PaymentResultKey},
	} {
		deadQueue := route.queue + ".dead"
		if _, err := ch.QueueDeclare(deadQueue, true, false, false, false, nil); err != nil {
			return err
		}
		if err := ch.QueueBind(deadQueue, route.queue, deadExchange, false, nil); err != nil {
			return err
		}
		args := amqp.Table{
			"x-queue-type":              "quorum",
			"x-delivery-limit":          int32(-1),
			"x-dead-letter-exchange":    deadExchange,
			"x-dead-letter-routing-key": route.queue,
		}
		if _, err := ch.QueueDeclare(route.queue, true, false, false, false, args); err != nil {
			return err
		}
		if err := ch.QueueBind(route.queue, route.key, exchange, false, nil); err != nil {
			return err
		}
	}
	return nil
}

func open(url string) (*amqp.Connection, *amqp.Channel, error) {
	conn, err := amqp.DialConfig(url, amqp.Config{
		Dial:      amqp.DefaultDial(5 * time.Second),
		Heartbeat: 10 * time.Second,
		Locale:    "en_US",
	})
	if err != nil {
		return nil, nil, err
	}
	ch, err := conn.Channel()
	if err == nil {
		err = declare(ch)
	}
	if err != nil {
		_ = conn.CloseDeadline(time.Now().Add(time.Second))
		return nil, nil, err
	}
	return conn, ch, nil
}

func reconnect(ctx context.Context, name, url string, work func(*amqp.Connection, *amqp.Channel) error) {
	for ctx.Err() == nil {
		conn, ch, err := open(url)
		if err == nil {
			err = work(conn, ch)
			_ = conn.CloseDeadline(time.Now().Add(time.Second))
		}
		if ctx.Err() != nil {
			return
		}
		log.Printf("%s: %v; retrying", name, err)
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
		}
	}
}

func closed(notice *amqp.Error) error {
	if notice != nil {
		return notice
	}
	return fmt.Errorf("RabbitMQ connection or channel closed")
}
