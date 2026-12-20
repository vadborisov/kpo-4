package main

import (
	"log"

	"kpo4/internal/broker"
	"kpo4/internal/payments"
	"kpo4/internal/run"
)

func main() {
	if err := run.Service(":8082", broker.Requests, payments.Migrate, payments.Router, payments.HandlePaymentRequest); err != nil {
		log.Fatal(err)
	}
}
