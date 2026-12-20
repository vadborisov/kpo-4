package run

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"kpo4/internal/broker"
	"kpo4/internal/events"
)

func Context() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

func Env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func HTTP(ctx context.Context, addr string, handler http.Handler) error {
	server := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      12 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	stopped := make(chan error, 1)
	go func() { stopped <- server.ListenAndServe() }()
	log.Printf("HTTP listening on %s", addr)
	select {
	case err := <-stopped:
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			_ = server.Close()
			return err
		}
		return nil
	}
}

func Service(
	addr, queue string,
	migrate func(context.Context, *pgxpool.Pool) error,
	router func(*pgxpool.Pool) http.Handler,
	handle func(context.Context, *pgxpool.Pool, events.Message) error,
) error {
	ctx, stop := Context()
	defer stop()

	dbURL, amqpURL := os.Getenv("DATABASE_URL"), os.Getenv("AMQP_URL")
	if dbURL == "" || amqpURL == "" {
		return errors.New("DATABASE_URL and AMQP_URL must be set")
	}
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		return fmt.Errorf("configure database: %w", err)
	}
	defer pool.Close()

	setup, cancel := context.WithTimeout(ctx, 10*time.Second)
	err = migrate(setup, pool)
	cancel()
	if err != nil {
		return fmt.Errorf("initialize database: %w", err)
	}

	var workers sync.WaitGroup
	workers.Go(func() { broker.PublishOutbox(ctx, pool, amqpURL) })
	workers.Go(func() {
		broker.Consume(ctx, amqpURL, queue, func(ctx context.Context, message events.Message) error {
			return handle(ctx, pool, message)
		})
	})
	err = HTTP(ctx, Env("LISTEN_ADDR", addr), router(pool))
	stop()
	workers.Wait()
	return err
}
