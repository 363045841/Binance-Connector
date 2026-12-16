// 本文件验证请求预算在服务端入口生效：一次慢请求必须在预算内返回 TIMEOUT。
package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"binanceconnector/internal/binance"
	"binanceconnector/internal/config"
	"binanceconnector/internal/model"
)

// TestRequestBudgetReturnsTimeout 验证慢上游在交互预算耗尽时返回 504 TIMEOUT，
// 而不是等到上游自己结束。
func TestRequestBudgetReturnsTimeout(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(300 * time.Millisecond)
		_, _ = w.Write([]byte(`[]`))
	}))
	defer up.Close()

	s := editMarket(apiSettings(t), model.MarketSpot, func(m *config.MarketSettings) { m.REST = up.URL })
	s.Budgets.Interactive = 60 * time.Millisecond
	api := New(binance.New(s, nil), s)
	defer api.Close()

	body := `{"sourceId":"binance","instrument":{"id":"binance:spot:BTCUSDT","providerRef":{"market":"spot","symbol":"BTCUSDT"}},"period":"1","adjustment":"none","aggregation":"original","limit":10}`
	start := time.Now()
	rec := httptest.NewRecorder()
	api.ServeHTTP(rec, httptest.NewRequest("POST", prefix+"/bars", strings.NewReader(body)))
	elapsed := time.Since(start)

	if rec.Code != http.StatusGatewayTimeout {
		t.Fatalf("状态 = %d，期望 504: %s", rec.Code, rec.Body.String())
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("超出预算后仍等待了 %s", elapsed)
	}
	var result struct {
		Error struct {
			Code      string `json:"code"`
			Retryable bool   `json:"retryable"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.Error.Code != "TIMEOUT" || result.Error.Retryable {
		t.Fatalf("预算耗尽应返回不可重试的 TIMEOUT: %+v", result.Error)
	}
}

// TestCallerHeaderCanOnlyShrinkBudget 验证调用方声明的预算只能缩小服务端预算。
func TestCallerHeaderCanOnlyShrinkBudget(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(200 * time.Millisecond)
		_, _ = w.Write([]byte(`[]`))
	}))
	defer up.Close()

	s := editMarket(apiSettings(t), model.MarketSpot, func(m *config.MarketSettings) { m.REST = up.URL })
	s.Budgets.Interactive = 2 * time.Second
	api := New(binance.New(s, nil), s)
	defer api.Close()

	body := `{"sourceId":"binance","instrument":{"id":"binance:spot:BTCUSDT","providerRef":{"market":"spot","symbol":"BTCUSDT"}},"period":"1","adjustment":"none","aggregation":"original","limit":10}`
	req := httptest.NewRequest("POST", prefix+"/bars", strings.NewReader(body))
	req.Header.Set("X-Request-Timeout-Ms", "20")
	start := time.Now()
	rec := httptest.NewRecorder()
	api.ServeHTTP(rec, req)
	if rec.Code != http.StatusGatewayTimeout {
		t.Fatalf("状态 = %d，期望 504: %s", rec.Code, rec.Body.String())
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("调用方预算未生效，耗时 %s", elapsed)
	}
}
