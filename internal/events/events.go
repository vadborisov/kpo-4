package events

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

const (
	PaymentRequestedKey = "payment.requested"
	PaymentResultKey    = "payment.result"

	OrderPending = "NEW"
	OrderPaid    = "FINISHED"
	OrderFailed  = "CANCELLED"

	FailureAccountNotFound   = "account_not_found"
	FailureInsufficientFunds = "insufficient_funds"

	MaxAmount int64 = 1_000_000_000_000
)

var ErrInvalidMessage = errors.New("invalid message")

type Message struct {
	ID   string
	Body []byte
}

type PaymentRequested struct {
	OrderID string `json:"order_id"`
	UserID  string `json:"user_id"`
	Amount  int64  `json:"amount"`
}

type PaymentResult struct {
	OrderID       string `json:"order_id"`
	UserID        string `json:"user_id"`
	Amount        int64  `json:"amount"`
	Status        string `json:"status"`
	FailureReason string `json:"failure_reason,omitempty"`
}

const OutboxSchema = `
CREATE TABLE IF NOT EXISTS outbox (
	id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
	routing_key text NOT NULL CHECK (routing_key IN ('payment.requested', 'payment.result')),
	body jsonb NOT NULL,
	created_at timestamptz NOT NULL DEFAULT now(),
	published_at timestamptz
);
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox (created_at, id) WHERE published_at IS NULL;
`

func InsertOutbox(ctx context.Context, tx pgx.Tx, key string, body []byte) error {
	_, err := tx.Exec(ctx, "INSERT INTO outbox (routing_key, body) VALUES ($1, $2)", key, body)
	return err
}

func ValidAmount(amount int64) bool {
	return amount >= 1 && amount <= MaxAmount
}

func ValidID(id string) bool {
	if len(id) != 36 {
		return false
	}
	for i := range len(id) {
		c := id[i]
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return false
			}
		default:
			if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
				return false
			}
		}
	}
	return true
}

func ValidUserID(id string) bool {
	if len(id) == 0 || len(id) > 64 {
		return false
	}
	for _, c := range id {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' ||
			c >= '0' && c <= '9' || c == '_' || c == '-' || c == '.') {
			return false
		}
	}
	return true
}
