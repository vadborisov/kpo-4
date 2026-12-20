package payments

import (
	"errors"
	"log/slog"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"kpo4/internal/httpapi"
)

type handlers struct {
	pool *pgxpool.Pool
}

func Router(pool *pgxpool.Pool) http.Handler {
	router := gin.New()
	router.Use(gin.Recovery())
	router.GET("/health", func(c *gin.Context) { httpapi.Health(c, pool) })

	h := handlers{pool: pool}
	router.POST("/accounts", h.create)
	router.POST("/accounts/top-up", h.topUp)
	router.GET("/accounts/balance", h.balance)
	return router
}

func (h handlers) create(c *gin.Context) {
	userID, ok := httpapi.UserID(c)
	if !ok {
		return
	}
	result, err := createAccount(c.Request.Context(), h.pool, userID)
	if writeAccountError(c, err) {
		return
	}
	c.JSON(http.StatusCreated, result)
}

func (h handlers) topUp(c *gin.Context) {
	userID, ok := httpapi.UserID(c)
	if !ok {
		return
	}
	var payload struct {
		Amount int64 `json:"amount"`
	}
	if !httpapi.JSON(c, &payload) {
		return
	}
	if !httpapi.CheckAmount(c, payload.Amount) {
		return
	}
	result, err := topUp(c.Request.Context(), h.pool, userID, payload.Amount)
	if writeAccountError(c, err) {
		return
	}
	c.JSON(http.StatusOK, result)
}

func (h handlers) balance(c *gin.Context) {
	userID, ok := httpapi.UserID(c)
	if !ok {
		return
	}
	result, err := getAccount(c.Request.Context(), h.pool, userID)
	if writeAccountError(c, err) {
		return
	}
	c.JSON(http.StatusOK, result)
}

func writeAccountError(c *gin.Context, err error) bool {
	switch {
	case err == nil:
		return false
	case errors.Is(err, errAccountExists):
		httpapi.Error(c, http.StatusConflict, "account_exists", "account already exists")
	case errors.Is(err, errBalanceLimit):
		httpapi.Error(c, http.StatusConflict, "balance_limit", "top-up would exceed the balance limit")
	case errors.Is(err, pgx.ErrNoRows):
		httpapi.Error(c, http.StatusNotFound, "account_not_found", "account does not exist")
	default:
		slog.ErrorContext(c.Request.Context(), "payments request failed", "route", c.FullPath(), "error", err)
		httpapi.Error(c, http.StatusInternalServerError, "internal_error", "could not complete the request")
	}
	return true
}
