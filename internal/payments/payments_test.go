package payments

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"kpo4/internal/events"
)

func testDatabase(t *testing.T) (context.Context, *pgxpool.Pool) {
	t.Helper()
	url := os.Getenv("PAYMENTS_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set PAYMENTS_TEST_DATABASE_URL to run with PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	config, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	schema := "payments_test_" + strings.ToLower(rand.Text())
	schemaSQL := pgx.Identifier{schema}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schemaSQL); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.Exec(cleanup, "DROP SCHEMA "+schemaSQL+" CASCADE"); err != nil {
			t.Errorf("drop test schema: %v", err)
		}
	})
	workerConfig := config.Copy()
	workerConfig.ConnConfig.RuntimeParams["search_path"] = schema
	workerConfig.MaxConns = 8
	pool, err := pgxpool.NewWithConfig(ctx, workerConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	return ctx, pool
}

func paymentRequest(t *testing.T, messageNumber, orderNumber int, userID string, amount int64) events.Message {
	t.Helper()
	request := events.PaymentRequested{
		OrderID: fmt.Sprintf("10000000-0000-4000-8000-%012d", orderNumber),
		UserID:  userID,
		Amount:  amount,
	}
	body, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	return events.Message{ID: fmt.Sprintf("20000000-0000-4000-8000-%012d", messageNumber), Body: body}
}

func assertBalance(t *testing.T, ctx context.Context, pool *pgxpool.Pool, userID string, want int64) {
	t.Helper()
	result, err := getAccount(ctx, pool, userID)
	if err != nil || result.Balance != want {
		t.Fatalf("balance for %s = %d, error = %v, want %d", userID, result.Balance, err, want)
	}
}

func TestInvalidPaymentRequestIsNotRetried(t *testing.T) {
	validID := "20000000-0000-4000-8000-000000000001"
	validOrder := "10000000-0000-4000-8000-000000000001"
	for _, message := range []events.Message{
		{ID: validID, Body: []byte(`{`)},
		{ID: validID, Body: []byte(`{"order_id":"invalid","user_id":"test","amount":100}`)},
		{ID: validID, Body: []byte(fmt.Sprintf(`{"order_id":"%s","user_id":"bad user","amount":100}`, validOrder))},
		{ID: validID, Body: []byte(fmt.Sprintf(`{"order_id":"%s","user_id":"test","amount":0}`, validOrder))},
		{ID: "invalid", Body: []byte(fmt.Sprintf(`{"order_id":"%s","user_id":"test","amount":100}`, validOrder))},
	} {
		if err := HandlePaymentRequest(context.Background(), nil, message); !errors.Is(err, events.ErrInvalidMessage) {
			t.Errorf("invalid request %s = %v, want invalid-message error", message.Body, err)
		}
	}
}

func TestAccountsAPI(t *testing.T) {
	_, pool := testDatabase(t)
	router := Router(pool)
	const userID = "account-owner"
	for _, test := range []struct {
		method string
		path   string
		user   string
		body   string
		code   int
	}{
		{http.MethodGet, "/health", "", "", http.StatusOK},
		{http.MethodGet, "/accounts/balance", "", "", http.StatusBadRequest},
		{http.MethodGet, "/accounts/balance", userID, "", http.StatusNotFound},
		{http.MethodPost, "/accounts", userID, "", http.StatusCreated},
		{http.MethodPost, "/accounts", userID, "", http.StatusConflict},
		{http.MethodPost, "/accounts/top-up", "other-user", `{"amount":1}`, http.StatusNotFound},
		{http.MethodPost, "/accounts/top-up", userID, `{"amount":0}`, http.StatusBadRequest},
		{http.MethodPost, "/accounts/top-up", userID, `{"amount":1.5}`, http.StatusBadRequest},
		{http.MethodPost, "/accounts/top-up", userID, fmt.Sprintf(`{"amount":%d}`, events.MaxAmount), http.StatusOK},
		{http.MethodPost, "/accounts/top-up", userID, `{"amount":1}`, http.StatusConflict},
		{http.MethodGet, "/accounts/balance", "other-user", "", http.StatusNotFound},
	} {
		request := httptest.NewRequest(test.method, test.path, strings.NewReader(test.body))
		if test.user != "" {
			request.Header.Set("X-User-ID", test.user)
		}
		recorder := httptest.NewRecorder()
		router.ServeHTTP(recorder, request)
		if recorder.Code != test.code {
			t.Errorf("%s %s (%s, %q) = %d (%s), want %d",
				test.method, test.path, test.user, test.body, recorder.Code, recorder.Body, test.code)
		}
	}
	request := httptest.NewRequest(http.MethodGet, "/accounts/balance", nil)
	request.Header.Set("X-User-ID", userID)
	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, request)
	var result account
	err := json.NewDecoder(recorder.Body).Decode(&result)
	if recorder.Code != http.StatusOK || err != nil || result != (account{UserID: userID, Balance: events.MaxAmount}) {
		t.Fatalf("balance response = %+v, status = %d, error = %v", result, recorder.Code, err)
	}
}

func TestConcurrentPaymentsAndTopUps(t *testing.T) {
	ctx, pool := testDatabase(t)
	const userID = "concurrent-user"
	if _, err := createAccount(ctx, pool, userID); err != nil {
		t.Fatal(err)
	}
	if _, err := topUp(ctx, pool, userID, 3000); err != nil {
		t.Fatal(err)
	}

	const orders = 10
	var workers sync.WaitGroup
	for i := 1; i <= orders; i++ {
		first := paymentRequest(t, i, i, userID, 200)
		alias := paymentRequest(t, i+orders, i, userID, 200)
		for _, message := range []events.Message{first, first, alias} {
			workers.Go(func() {
				if err := HandlePaymentRequest(ctx, pool, message); err != nil {
					t.Errorf("process %s: %v", message.ID, err)
				}
			})
		}
	}
	const topUps = 20
	for range topUps {
		workers.Go(func() {
			if _, err := topUp(ctx, pool, userID, 25); err != nil {
				t.Errorf("top up: %v", err)
			}
		})
	}
	workers.Wait()
	assertBalance(t, ctx, pool, userID, 3000-orders*200+topUps*25)

	var paymentCount, outboxCount int
	err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM payments WHERE status = $1), (SELECT count(*) FROM outbox)`,
		events.OrderPaid).Scan(&paymentCount, &outboxCount)
	if err != nil || paymentCount != orders || outboxCount != orders {
		t.Fatalf("paid = %d, outbox = %d, error = %v, want %d of each", paymentCount, outboxCount, err, orders)
	}
	conflict := paymentRequest(t, 100, 1, userID, 70)
	if err := HandlePaymentRequest(ctx, pool, conflict); !errors.Is(err, events.ErrInvalidMessage) {
		t.Fatalf("conflicting order replay error = %v, want invalid message", err)
	}
	assertBalance(t, ctx, pool, userID, 3000-orders*200+topUps*25)
}

func TestConcurrentDebitsCannotOverdraw(t *testing.T) {
	ctx, pool := testDatabase(t)
	const userID = "limited-user"
	if _, err := createAccount(ctx, pool, userID); err != nil {
		t.Fatal(err)
	}
	if _, err := topUp(ctx, pool, userID, 100); err != nil {
		t.Fatal(err)
	}

	const orders = 12
	var workers sync.WaitGroup
	for i := 1; i <= orders; i++ {
		message := paymentRequest(t, i, i, userID, 70)
		workers.Go(func() {
			if err := HandlePaymentRequest(ctx, pool, message); err != nil {
				t.Errorf("process %s: %v", message.ID, err)
			}
		})
	}
	workers.Wait()
	assertBalance(t, ctx, pool, userID, 30)

	var declined int
	err := pool.QueryRow(ctx, `SELECT count(*) FROM payments WHERE status = $1 AND failure_reason = $2`,
		events.OrderFailed, events.FailureInsufficientFunds).Scan(&declined)
	if err != nil || declined != orders-1 {
		t.Fatalf("declined = %d, error = %v, want %d", declined, err, orders-1)
	}
	if _, err := topUp(ctx, pool, userID, 100); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= orders; i++ {
		if err := HandlePaymentRequest(ctx, pool, paymentRequest(t, i+orders, i, userID, 70)); err != nil {
			t.Fatal(err)
		}
	}
	assertBalance(t, ctx, pool, userID, 130)
}

func TestOutboxFailureRollsBackDebitAndInbox(t *testing.T) {
	ctx, pool := testDatabase(t)
	const userID = "rollback-user"
	if _, err := createAccount(ctx, pool, userID); err != nil {
		t.Fatal(err)
	}
	if _, err := topUp(ctx, pool, userID, 100); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `ALTER TABLE outbox ADD CONSTRAINT reject_outbox CHECK (false)`); err != nil {
		t.Fatal(err)
	}
	message := paymentRequest(t, 1, 1, userID, 70)
	if err := HandlePaymentRequest(ctx, pool, message); err == nil || errors.Is(err, events.ErrInvalidMessage) {
		t.Fatalf("outbox failure error = %v, want a retryable database error", err)
	}
	assertBalance(t, ctx, pool, userID, 100)

	var inboxCount, paymentCount int
	err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM payment_inbox), (SELECT count(*) FROM payments)`).Scan(&inboxCount, &paymentCount)
	if err != nil || inboxCount != 0 || paymentCount != 0 {
		t.Fatalf("inbox = %d, payments = %d, error = %v, want zero records", inboxCount, paymentCount, err)
	}
	if _, err := pool.Exec(ctx, `ALTER TABLE outbox DROP CONSTRAINT reject_outbox`); err != nil {
		t.Fatal(err)
	}
	if err := HandlePaymentRequest(ctx, pool, message); err != nil {
		t.Fatal(err)
	}
	assertBalance(t, ctx, pool, userID, 30)
}
