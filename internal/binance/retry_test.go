// 本文件验证上游重试只发生在连接层、并受请求预算与进程级令牌桶约束。
package binance

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"binanceconnector/internal/budget"
	"binanceconnector/internal/model"
)

// closeFirstConnection 让第一个请求在写出响应前断开连接，模拟陈旧连接。
func closeFirstConnection(hits *atomic.Int32, body string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			hijacker, ok := w.(http.Hijacker)
			if !ok {
				return
			}
			conn, _, err := hijacker.Hijack()
			if err == nil {
				_ = conn.Close()
			}
			return
		}
		_, _ = w.Write([]byte(body))
	}
}

// TestConnectionFailureRetriedWithinBudget 验证连接层失败在预算内重试一次后成功。
func TestConnectionFailureRetriedWithinBudget(t *testing.T) {
	var hits atomic.Int32
	up := httptest.NewServer(closeFirstConnection(&hits, `{}`))
	defer up.Close()
	s := withREST(settingsForTest(t), model.MarketSpot, up.URL)
	c := New(s, nil)
	defer c.Close()

	ctx, _, cancel := budget.Start(context.Background(), 2*time.Second)
	defer cancel()
	if err := c.Ping(ctx, model.MarketSpot); err != nil {
		t.Fatalf("连接层失败应被重试: %v", err)
	}
	if got := hits.Load(); got != 2 {
		t.Fatalf("上游命中 %d 次，期望 2 次", got)
	}
}

// TestGlobalRetryBudgetStopsRetry 验证进程级令牌桶耗尽时不再重试。
func TestGlobalRetryBudgetStopsRetry(t *testing.T) {
	var hits atomic.Int32
	up := httptest.NewServer(closeFirstConnection(&hits, `{}`))
	defer up.Close()
	s := withREST(settingsForTest(t), model.MarketSpot, up.URL)
	c := New(s, nil)
	defer c.Close()
	for i := 0; i < 5; i++ {
		if !c.retries.Take() {
			t.Fatalf("初始令牌应允许第 %d 次", i+1)
		}
	}

	ctx, _, cancel := budget.Start(context.Background(), 2*time.Second)
	defer cancel()
	if err := c.Ping(ctx, model.MarketSpot); err == nil {
		t.Fatal("令牌耗尽后应直接返回失败")
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("令牌耗尽仍访问上游 %d 次", got)
	}
}

// TestServerErrorIsNotRetried 验证 5xx 不属于连接层失败，不触发重试。
func TestServerErrorIsNotRetried(t *testing.T) {
	var hits atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(`{"code":-1000,"msg":"unavailable"}`))
	}))
	defer up.Close()
	s := withREST(settingsForTest(t), model.MarketSpot, up.URL)
	c := New(s, nil)
	defer c.Close()

	ctx, _, cancel := budget.Start(context.Background(), 2*time.Second)
	defer cancel()
	if err := c.Ping(ctx, model.MarketSpot); err == nil {
		t.Fatal("5xx 应返回错误")
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("5xx 不应重试，上游命中 %d 次", got)
	}
}
