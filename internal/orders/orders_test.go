package orders

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"kpo4/internal/events"
)

func TestOrderFlow(t *testing.T) {
	pool := testDatabase(t)
	ctx := t.Context()
	api := Router(pool)

	empty := request(t, api, http.MethodGet, "/orders", "alice", "", http.StatusOK)
	if strings.TrimSpace(empty.Body.String()) != "[]" {
		t.Fatalf("empty order list = %s", empty.Body)
	}
	response := request(t, api, http.MethodPost, "/orders", "alice",
		`{"amount":500,"description":"  Блокнот  "}`, http.StatusAccepted)
	created := decodeOrder(t, response)
	path := "/orders/" + created.ID
	if created.UserID != "alice" || created.Amount != 500 || created.Description != "Блокнот" ||
		created.Status != events.OrderPending || created.CreatedAt.IsZero() || response.Header().Get("Location") != path {
		t.Fatalf("created order = %+v, Location = %q", created, response.Header().Get("Location"))
	}
	request(t, api, http.MethodGet, path, "bob", "", http.StatusNotFound)
	list := request(t, api, http.MethodGet, "/orders", "alice", "", http.StatusOK)
	var items []order
	if err := json.Unmarshal(list.Body.Bytes(), &items); err != nil || len(items) != 1 || items[0].ID != created.ID {
		t.Fatalf("unexpected order list %s (decode error: %v)", list.Body, err)
	}

	var routingKey string
	var eventBody []byte
	if err := pool.QueryRow(ctx, `SELECT routing_key, body FROM outbox`).Scan(&routingKey, &eventBody); err != nil {
		t.Fatal(err)
	}
	var event events.PaymentRequested
	if err := json.Unmarshal(eventBody, &event); err != nil || routingKey != events.PaymentRequestedKey ||
		event.OrderID != created.ID || event.UserID != created.UserID || event.Amount != created.Amount {
		t.Fatalf("unexpected outbox message %s %s (decode error: %v)", routingKey, eventBody, err)
	}

	result := events.PaymentResult{
		OrderID: created.ID,
		UserID:  created.UserID,
		Amount:  created.Amount,
		Status:  events.OrderPaid,
	}
	messageID := "8d656866-401d-4194-912b-7275ff807b07"
	wrong := result
	wrong.Amount++
	if err := HandlePaymentResult(ctx, pool, resultMessage(t, messageID, wrong)); !errors.Is(err, events.ErrInvalidMessage) {
		t.Fatalf("mismatched payment result error = %v", err)
	}
	message := resultMessage(t, messageID, result)
	if err := HandlePaymentResult(ctx, pool, message); err != nil {
		t.Fatal(err)
	}
	finished := decodeOrder(t, request(t, api, http.MethodGet, path, "alice", "", http.StatusOK))
	if finished.Status != events.OrderPaid || finished.FailureReason != "" {
		t.Fatalf("unexpected paid order %+v", finished)
	}

	if err := HandlePaymentResult(ctx, pool, message); err != nil {
		t.Fatal(err)
	}
	secondMessageID := "78999d5a-8f66-47f3-908e-df06be1b3405"
	if err := HandlePaymentResult(ctx, pool, resultMessage(t, secondMessageID, result)); err != nil {
		t.Fatal(err)
	}
	duplicate := decodeOrder(t, request(t, api, http.MethodGet, path, "alice", "", http.StatusOK))
	if duplicate.Status != finished.Status || !duplicate.UpdatedAt.Equal(finished.UpdatedAt) {
		t.Fatalf("duplicate result changed order: %+v -> %+v", finished, duplicate)
	}

	result.Status = events.OrderFailed
	result.FailureReason = events.FailureInsufficientFunds
	if err := HandlePaymentResult(ctx, pool, resultMessage(t, "bd65a417-2658-43df-b565-58263f8f75ad", result)); !errors.Is(err, events.ErrInvalidMessage) {
		t.Fatalf("conflicting result error = %v", err)
	}
	var inboxCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM inbox`).Scan(&inboxCount); err != nil || inboxCount != 2 {
		t.Fatalf("inbox has %d rows (query error: %v)", inboxCount, err)
	}

	second := decodeOrder(t, request(t, api, http.MethodPost, "/orders", "alice", `{"amount":501}`, http.StatusAccepted))
	result.OrderID = second.ID
	result.Amount = second.Amount
	if err := HandlePaymentResult(ctx, pool, resultMessage(t, "1d384b7c-c48a-44a7-a136-e3053eedce10", result)); err != nil {
		t.Fatal(err)
	}
	cancelled := decodeOrder(t, request(t, api, http.MethodGet, "/orders/"+second.ID, "alice", "", http.StatusOK))
	if cancelled.Status != events.OrderFailed || cancelled.FailureReason != events.FailureInsufficientFunds {
		t.Fatalf("unexpected cancelled order %+v", cancelled)
	}
}

func TestOutboxFailureRollsBackOrder(t *testing.T) {
	pool := testDatabase(t)
	ctx := t.Context()
	if _, err := pool.Exec(ctx, `ALTER TABLE outbox ADD CONSTRAINT reject_test_events CHECK (false)`); err != nil {
		t.Fatal(err)
	}
	api := Router(pool)
	request(t, api, http.MethodPost, "/orders", "alice", `{"amount":500}`, http.StatusInternalServerError)
	empty := request(t, api, http.MethodGet, "/orders", "alice", "", http.StatusOK)
	if strings.TrimSpace(empty.Body.String()) != "[]" {
		t.Fatalf("order was saved without a message: %s", empty.Body)
	}
}

func TestOrderValidation(t *testing.T) {
	api := Router(nil)
	for _, body := range []string{
		`{"amount":0}`,
		`{"amount":1.25}`,
		`{"amount":1000000000001}`,
		`{"amount":1,"description":"\u0000"}`,
		`{"amount":1,"description":"` + strings.Repeat("а", 501) + `"}`,
	} {
		request(t, api, http.MethodPost, "/orders", "alice", body, http.StatusBadRequest)
	}
	request(t, api, http.MethodGet, "/orders/invalid-id", "alice", "", http.StatusBadRequest)
}

func request(t *testing.T, api http.Handler, method, path, userID, body string, status int) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("X-User-ID", userID)
	req.Header.Set("Content-Type", "application/json")
	res := httptest.NewRecorder()
	api.ServeHTTP(res, req)
	if res.Code != status {
		t.Fatalf("%s %s got status %d, want %d (response: %s)", method, path, res.Code, status, res.Body)
	}
	return res
}

func decodeOrder(t *testing.T, response *httptest.ResponseRecorder) order {
	t.Helper()
	var result order
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	return result
}

func resultMessage(t *testing.T, id string, result events.PaymentResult) events.Message {
	t.Helper()
	body, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	return events.Message{ID: id, Body: body}
}

func testDatabase(t *testing.T) *pgxpool.Pool {
	t.Helper()
	databaseURL := os.Getenv("ORDERS_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("set ORDERS_TEST_DATABASE_URL to run PostgreSQL tests")
	}
	ctx := t.Context()
	admin, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	var schemaID string
	if err := admin.QueryRow(ctx, `SELECT gen_random_uuid()::text`).Scan(&schemaID); err != nil {
		t.Fatal(err)
	}
	name := pgx.Identifier{"orders_test_" + strings.ReplaceAll(schemaID, "-", "")}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.Exec(ctx, "DROP SCHEMA "+name+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	config.ConnConfig.RuntimeParams["search_path"] = name
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	return pool
}
