package orders

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"kpo4/internal/events"
)

//go:embed schema.sql
var schema string

const orderColumns = `id, user_id, amount, description, status, failure_reason, created_at, updated_at`

type order struct {
	ID            string    `json:"id"`
	UserID        string    `json:"user_id"`
	Amount        int64     `json:"amount"`
	Description   string    `json:"description"`
	Status        string    `json:"status"`
	FailureReason string    `json:"failure_reason,omitempty"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
}

func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(1106, 1)`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, schema+"\n"+events.OutboxSchema)
		return err
	})
}

func createOrder(ctx context.Context, pool *pgxpool.Pool, userID, description string, amount int64) (order, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return order{}, err
	}
	defer tx.Rollback(ctx)

	created, err := scanOrder(tx.QueryRow(ctx, `
		INSERT INTO orders (user_id, amount, description, status)
		VALUES ($1, $2, $3, $4)
		RETURNING `+orderColumns, userID, amount, description, events.OrderPending))
	if err != nil {
		return order{}, err
	}
	body, err := json.Marshal(events.PaymentRequested{
		OrderID: created.ID,
		UserID:  created.UserID,
		Amount:  created.Amount,
	})
	if err != nil {
		return order{}, err
	}
	if err := events.InsertOutbox(ctx, tx, events.PaymentRequestedKey, body); err != nil {
		return order{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return order{}, err
	}
	return created, nil
}

func listOrders(ctx context.Context, pool *pgxpool.Pool, userID string) ([]order, error) {
	rows, err := pool.Query(ctx, `
		SELECT `+orderColumns+` FROM orders WHERE user_id = $1
		ORDER BY created_at DESC, id DESC`, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	result := []order{}
	for rows.Next() {
		item, err := scanOrder(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, item)
	}
	return result, rows.Err()
}

func findOrder(ctx context.Context, pool *pgxpool.Pool, userID, id string) (order, error) {
	return scanOrder(pool.QueryRow(ctx, `
		SELECT `+orderColumns+` FROM orders WHERE user_id = $1 AND id = $2`, userID, id))
}

func scanOrder(row pgx.Row) (order, error) {
	var item order
	err := row.Scan(&item.ID, &item.UserID, &item.Amount, &item.Description, &item.Status,
		&item.FailureReason, &item.CreatedAt, &item.UpdatedAt)
	return item, err
}

func HandlePaymentResult(ctx context.Context, pool *pgxpool.Pool, message events.Message) error {
	var result events.PaymentResult
	if err := json.Unmarshal(message.Body, &result); err != nil {
		return fmt.Errorf("%w: malformed payment result: %v", events.ErrInvalidMessage, err)
	}
	if !validPaymentResult(message.ID, result) {
		return fmt.Errorf("%w: invalid payment result fields", events.ErrInvalidMessage)
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	inserted, err := tx.Exec(ctx, `INSERT INTO inbox (message_id) VALUES ($1) ON CONFLICT DO NOTHING`, message.ID)
	if err != nil {
		return err
	}
	if inserted.RowsAffected() == 0 {
		return tx.Commit(ctx)
	}

	var userID, status, reason string
	var amount int64
	err = tx.QueryRow(ctx, `
		SELECT user_id, amount, status, failure_reason FROM orders WHERE id = $1 FOR UPDATE`, result.OrderID,
	).Scan(&userID, &amount, &status, &reason)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%w: payment result refers to an unknown order", events.ErrInvalidMessage)
	}
	if err != nil {
		return err
	}
	if userID != result.UserID || amount != result.Amount {
		return fmt.Errorf("%w: order and payment details do not match", events.ErrInvalidMessage)
	}
	if status != events.OrderPending {
		if status != result.Status || reason != result.FailureReason {
			return fmt.Errorf("%w: payment result conflicts with the order status", events.ErrInvalidMessage)
		}
		return tx.Commit(ctx)
	}

	if _, err := tx.Exec(ctx, `
		UPDATE orders SET status = $2, failure_reason = $3, updated_at = clock_timestamp() WHERE id = $1`,
		result.OrderID, result.Status, result.FailureReason,
	); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func validPaymentResult(messageID string, result events.PaymentResult) bool {
	if !events.ValidID(messageID) || !events.ValidID(result.OrderID) || !events.ValidUserID(result.UserID) ||
		!events.ValidAmount(result.Amount) {
		return false
	}
	switch result.Status {
	case events.OrderPaid:
		return result.FailureReason == ""
	case events.OrderFailed:
		return result.FailureReason == events.FailureAccountNotFound || result.FailureReason == events.FailureInsufficientFunds
	default:
		return false
	}
}
