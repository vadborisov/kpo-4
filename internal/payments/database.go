package payments

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"kpo4/internal/events"
)

var (
	errAccountExists = errors.New("account already exists")
	errBalanceLimit  = errors.New("balance limit exceeded")
)

type account struct {
	UserID  string `json:"user_id"`
	Balance int64  `json:"balance"`
}

func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	schema := fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS accounts (
			user_id text PRIMARY KEY,
			balance bigint NOT NULL DEFAULT 0 CHECK (balance BETWEEN 0 AND %d)
		);
		CREATE TABLE IF NOT EXISTS payment_inbox (
			message_id uuid PRIMARY KEY,
			order_id uuid NOT NULL UNIQUE,
			user_id text NOT NULL,
			amount bigint NOT NULL CHECK (amount BETWEEN 1 AND %d),
			received_at timestamptz NOT NULL DEFAULT now()
		);
		CREATE TABLE IF NOT EXISTS payments (
			order_id uuid PRIMARY KEY REFERENCES payment_inbox (order_id),
			status text NOT NULL,
			failure_reason text,
			CHECK (
				(status = '%s' AND failure_reason IS NULL) OR
				(status = '%s' AND failure_reason IS NOT NULL AND failure_reason IN ('%s', '%s'))
			)
		);
	`, events.MaxAmount, events.MaxAmount, events.OrderPaid, events.OrderFailed,
		events.FailureAccountNotFound, events.FailureInsufficientFunds)

	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(1106, 2)`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, schema+events.OutboxSchema)
		return err
	})
}

func createAccount(ctx context.Context, pool *pgxpool.Pool, userID string) (account, error) {
	result := account{UserID: userID}
	err := pool.QueryRow(ctx, `
		INSERT INTO accounts (user_id) VALUES ($1)
		ON CONFLICT (user_id) DO NOTHING
		RETURNING balance`, userID).Scan(&result.Balance)
	if errors.Is(err, pgx.ErrNoRows) {
		return account{}, errAccountExists
	}
	return result, err
}

func getAccount(ctx context.Context, pool *pgxpool.Pool, userID string) (account, error) {
	result := account{UserID: userID}
	err := pool.QueryRow(ctx, `SELECT balance FROM accounts WHERE user_id = $1`, userID).Scan(&result.Balance)
	return result, err
}

func topUp(ctx context.Context, pool *pgxpool.Pool, userID string, amount int64) (account, error) {
	result := account{UserID: userID}
	err := pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		balance, err := lockBalance(ctx, tx, userID)
		if err != nil {
			return err
		}
		if balance > events.MaxAmount-amount {
			return errBalanceLimit
		}
		return tx.QueryRow(ctx, `
			UPDATE accounts SET balance = balance + $2 WHERE user_id = $1
			RETURNING balance`, userID, amount).Scan(&result.Balance)
	})
	return result, err
}

func lockBalance(ctx context.Context, tx pgx.Tx, userID string) (int64, error) {
	var balance int64
	err := tx.QueryRow(ctx, `SELECT balance FROM accounts WHERE user_id = $1 FOR UPDATE`, userID).Scan(&balance)
	return balance, err
}
