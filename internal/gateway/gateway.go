package gateway

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"time"
)

func Router(ordersURL, paymentsURL string) (http.Handler, error) {
	orders, err := proxy(ordersURL)
	if err != nil {
		return nil, fmt.Errorf("configure Orders URL: %w", err)
	}
	payments, err := proxy(paymentsURL)
	if err != nil {
		return nil, fmt.Errorf("configure Payments URL: %w", err)
	}

	router := http.NewServeMux()
	router.Handle("/orders", orders)
	router.Handle("/orders/", orders)
	router.Handle("/accounts", payments)
	router.Handle("/accounts/", payments)
	router.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	return router, nil
}

func proxy(rawURL string) (*httputil.ReverseProxy, error) {
	target, err := url.Parse(rawURL)
	if err != nil {
		return nil, err
	}
	if target.Host == "" || (target.Scheme != "http" && target.Scheme != "https") {
		return nil, errors.New("expected an absolute HTTP or HTTPS URL")
	}

	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DialContext = (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	transport.ResponseHeaderTimeout = 5 * time.Second

	return &httputil.ReverseProxy{
		Transport: transport,
		Rewrite: func(req *httputil.ProxyRequest) {
			req.SetURL(target)
		},
		ErrorHandler: func(w http.ResponseWriter, req *http.Request, err error) {
			if req.Context().Err() != nil {
				return
			}
			log.Printf("proxy to %s: %v", target.Host, err)
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				writeJSON(w, http.StatusGatewayTimeout, map[string]string{
					"code": "service_timeout", "message": "Service did not respond in time",
				})
				return
			}
			writeJSON(w, http.StatusBadGateway, map[string]string{
				"code": "service_unavailable", "message": "Service is unavailable",
			})
		},
	}, nil
}

func writeJSON(w http.ResponseWriter, status int, body map[string]string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
