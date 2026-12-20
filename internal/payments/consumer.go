package payments

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"kpo4/internal/events"
)

func HandlePaymentRequest(ctx context.Context, pool *pgxpool.Pool, message events.Message) error {
	var request events.PaymentRequested
	if err := json.Unmarshal(message.Body, &request); err != nil {
		return fmt.Errorf("%w: malformed payment request: %v", events.ErrInvalidMessage, err)
	}
	if !events.ValidID(message.ID) || !events.ValidID(request.OrderID) || !events.ValidUserID(request.UserID) ||
		!events.ValidAmount(request.Amount) {
		return fmt.Errorf("%w: invalid payment request fields", events.ErrInvalidMessage)
	}
	return pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		inserted, err := tx.Exec(ctx, `
			INSERT INTO payment_inbox (message_id, order_id, user_id, amount)
			VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING`,
			message.ID, request.OrderID, request.UserID, request.Amount)
		if err != nil {
			return fmt.Errorf("insert payment inbox: %w", err)
		}
		if inserted.RowsAffected() == 0 {
			return checkDuplicate(ctx, tx, message.ID, request)
		}

		failure, err := debit(ctx, tx, request.UserID, request.Amount)
		if err != nil {
			return fmt.Errorf("debit account: %w", err)
		}
		status := events.OrderPaid
		if failure != "" {
			status = events.OrderFailed
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO payments (order_id, status, failure_reason) VALUES ($1, $2, NULLIF($3::text, ''))`,
			request.OrderID, status, failure); err != nil {
			return fmt.Errorf("record payment result: %w", err)
		}

		result := events.PaymentResult{
			OrderID:       request.OrderID,
			UserID:        request.UserID,
			Amount:        request.Amount,
			Status:        status,
			FailureReason: failure,
		}
		body, err := json.Marshal(result)
		if err != nil {
			return fmt.Errorf("encode payment result: %w", err)
		}
		if err := events.InsertOutbox(ctx, tx, events.PaymentResultKey, body); err != nil {
			return fmt.Errorf("insert payment outbox: %w", err)
		}
		return nil
	})
}

func checkDuplicate(ctx context.Context, tx pgx.Tx, messageID string, request events.PaymentRequested) error {
	var orderID, userID string
	var amount int64
	err := tx.QueryRow(ctx, `
		SELECT order_id::text, user_id, amount FROM payment_inbox
		WHERE message_id = $1 OR order_id = $2
		ORDER BY (message_id = $1) DESC LIMIT 1`, messageID, request.OrderID).Scan(&orderID, &userID, &amount)
	if err != nil {
		return fmt.Errorf("read existing payment inbox record: %w", err)
	}
	if orderID != request.OrderID || userID != request.UserID || amount != request.Amount {
		return fmt.Errorf("%w: duplicate payment request has different fields", events.ErrInvalidMessage)
	}
	return nil
}

func debit(ctx context.Context, tx pgx.Tx, userID string, amount int64) (string, error) {
	balance, err := lockBalance(ctx, tx, userID)
	if errors.Is(err, pgx.ErrNoRows) {
		return events.FailureAccountNotFound, nil
	}
	if err != nil {
		return "", err
	}
	if balance < amount {
		return events.FailureInsufficientFunds, nil
	}
	updated, err := tx.Exec(ctx, `
		UPDATE accounts SET balance = balance - $2 WHERE user_id = $1 AND balance >= $2`, userID, amount)
	if err == nil && updated.RowsAffected() != 1 {
		return "", errors.New("locked account could not be debited")
	}
	return "", err
}
