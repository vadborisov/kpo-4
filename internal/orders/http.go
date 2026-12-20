package orders

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"kpo4/internal/events"
	"kpo4/internal/httpapi"
)

const maxDescriptionLength = 500

type createRequest struct {
	Amount      int64  `json:"amount"`
	Description string `json:"description"`
}

func Router(pool *pgxpool.Pool) http.Handler {
	router := gin.New()
	router.Use(gin.Recovery())
	router.GET("/health", func(c *gin.Context) { httpapi.Health(c, pool) })
	router.POST("/orders", func(c *gin.Context) { create(c, pool) })
	router.GET("/orders", func(c *gin.Context) { list(c, pool) })
	router.GET("/orders/:id", func(c *gin.Context) { get(c, pool) })
	return router
}

func create(c *gin.Context, pool *pgxpool.Pool) {
	userID, ok := httpapi.UserID(c)
	if !ok {
		return
	}
	var request createRequest
	if !httpapi.JSON(c, &request) {
		return
	}
	if !httpapi.CheckAmount(c, request.Amount) {
		return
	}
	description := strings.TrimSpace(request.Description)
	if utf8.RuneCountInString(description) > maxDescriptionLength || strings.ContainsRune(description, 0) {
		httpapi.Error(c, http.StatusBadRequest, "invalid_description",
			fmt.Sprintf("description must contain at most %d characters and no NUL bytes", maxDescriptionLength))
		return
	}

	created, err := createOrder(c.Request.Context(), pool, userID, description, request.Amount)
	if err != nil {
		internalError(c, "create order", err)
		return
	}
	c.Header("Location", "/orders/"+created.ID)
	c.JSON(http.StatusAccepted, created)
}

func list(c *gin.Context, pool *pgxpool.Pool) {
	userID, ok := httpapi.UserID(c)
	if !ok {
		return
	}
	items, err := listOrders(c.Request.Context(), pool, userID)
	if err != nil {
		internalError(c, "list orders", err)
		return
	}
	c.JSON(http.StatusOK, items)
}

func get(c *gin.Context, pool *pgxpool.Pool) {
	userID, ok := httpapi.UserID(c)
	if !ok {
		return
	}
	id := strings.ToLower(c.Param("id"))
	if !events.ValidID(id) {
		httpapi.Error(c, http.StatusBadRequest, "invalid_order_id", "order id must be a UUID")
		return
	}
	item, err := findOrder(c.Request.Context(), pool, userID, id)
	if errors.Is(err, pgx.ErrNoRows) {
		httpapi.Error(c, http.StatusNotFound, "order_not_found", "order not found")
		return
	}
	if err != nil {
		internalError(c, "find order", err)
		return
	}
	c.JSON(http.StatusOK, item)
}

func internalError(c *gin.Context, action string, err error) {
	slog.ErrorContext(c.Request.Context(), action, "error", err)
	httpapi.Error(c, http.StatusInternalServerError, "internal_error", "could not complete the request")
}
