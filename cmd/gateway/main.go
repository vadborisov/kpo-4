package main

import (
	"log"

	"kpo4/internal/gateway"
	"kpo4/internal/run"
)

func main() {
	ctx, stop := run.Context()
	defer stop()

	router, err := gateway.Router(
		run.Env("ORDERS_URL", "http://127.0.0.1:8081"),
		run.Env("PAYMENTS_URL", "http://127.0.0.1:8082"),
	)
	if err != nil {
		log.Fatal(err)
	}
	if err := run.HTTP(ctx, run.Env("LISTEN_ADDR", ":8080"), router); err != nil {
		log.Fatal(err)
	}
}
