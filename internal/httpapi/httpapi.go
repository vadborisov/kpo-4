package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"

	"kpo4/internal/events"
)

func Error(c *gin.Context, status int, code, message string) {
	c.JSON(status, gin.H{"code": code, "message": message})
}

func UserID(c *gin.Context) (string, bool) {
	values := c.Request.Header.Values("X-User-ID")
	if len(values) != 1 || !events.ValidUserID(values[0]) {
		Error(c, http.StatusBadRequest, "invalid_user_id", "X-User-ID must contain 1 to 64 letters, digits, dots, underscores or hyphens")
		return "", false
	}
	return values[0], true
}

func CheckAmount(c *gin.Context, amount int64) bool {
	if events.ValidAmount(amount) {
		return true
	}
	Error(c, http.StatusBadRequest, "invalid_amount",
		fmt.Sprintf("amount must be an integer between 1 and %d kopecks", events.MaxAmount))
	return false
}

func JSON(c *gin.Context, dst any) bool {
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 8<<10)
	decoder := json.NewDecoder(c.Request.Body)
	decoder.DisallowUnknownFields()
	err := decoder.Decode(dst)
	if err == nil {
		err = decoder.Decode(new(any))
		if errors.Is(err, io.EOF) {
			return true
		}
	}
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		Error(c, http.StatusRequestEntityTooLarge, "body_too_large", "JSON body must be at most 8 KiB")
	} else {
		Error(c, http.StatusBadRequest, "invalid_json", "Expected one JSON object with the documented fields")
	}
	return false
}

func Health(c *gin.Context, pool *pgxpool.Pool) {
	if err := pool.Ping(c.Request.Context()); err != nil {
		Error(c, http.StatusServiceUnavailable, "database_unavailable", "Database is unavailable")
		return
	}
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}
