package main

import (
	"log"

	"kpo4/internal/broker"
	"kpo4/internal/orders"
	"kpo4/internal/run"
)

func main() {
	if err := run.Service(":8081", broker.Results, orders.Migrate, orders.Router, orders.HandlePaymentResult); err != nil {
		log.Fatal(err)
	}
}
