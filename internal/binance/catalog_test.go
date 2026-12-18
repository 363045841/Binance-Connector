package binance

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"binanceconnector/internal/model"
)

const testFilters = `[{"filterType":"PRICE_FILTER","tickSize":"0.01"},{"filterType":"LOT_SIZE","stepSize":"0.01"}]`

func spotCatalog(symbol string) string {
	return fmt.Sprintf(`{"symbols":[{"symbol":"%s","status":"TRADING","baseAsset":"BTC","quoteAsset":"USDT","filters":%s}]}`, symbol, testFilters)
}

func perpCatalog(symbol string) string {
	return fmt.Sprintf(`{"symbols":[{"symbol":"%s","status":"TRADING","baseAsset":"BTC","quoteAsset":"USDT","contractType":"PERPETUAL","filters":%s}]}`, symbol, testFilters)
}

func catalogTestClient(t *testing.T, serverURL string) *Client {
	t.Helper()
	s := withREST(settingsForTest(t), model.MarketSpot, serverURL)
	s = withREST(s, model.MarketPerp, serverURL)
	c := New(s, nil)
	t.Cleanup(c.Close)
	return c
}

func TestStartupCatalogWarmupFetchesMarketsConcurrently(t *testing.T) {
	started := make(chan string, 2)
	release := make(chan struct{})
	var spotCalls, perpCalls atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v3/exchangeInfo":
			spotCalls.Add(1)
			started <- "spot"
			<-release
			_, _ = w.Write([]byte(spotCatalog("BTCUSDT")))
		case "/fapi/v1/exchangeInfo":
			perpCalls.Add(1)
			started <- "perp"
			<-release
			_, _ = w.Write([]byte(perpCatalog("ETHUSDT")))
		default:
			http.NotFound(w, r)
		}
	}))
	defer up.Close()
	c := catalogTestClient(t, up.URL)

	c.StartCatalogRefresh()
	seen := map[string]bool{}
	for range 2 {
		select {
		case market := <-started:
			seen[market] = true
		case <-time.After(2 * time.Second):
			t.Fatal("启动预热未并发发起现货与永续目录请求")
		}
	}
	if !seen["spot"] || !seen["perp"] {
		t.Fatalf("并发启动市场不完整: %v", seen)
	}
	close(release)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	spot, err := c.Instruments(ctx, model.MarketSpot)
	if err != nil || len(spot) != 1 || spot[0].Symbol != "BTCUSDT" {
		t.Fatalf("现货目录 = %+v, %v", spot, err)
	}
	perp, err := c.Instruments(ctx, model.MarketPerp)
	if err != nil || len(perp) != 1 || perp[0].Symbol != "ETHUSDT" {
		t.Fatalf("永续目录 = %+v, %v", perp, err)
	}
	if spotCalls.Load() != 1 || perpCalls.Load() != 1 {
		t.Fatalf("每个市场应只拉取一次: spot=%d perp=%d", spotCalls.Load(), perpCalls.Load())
	}
}

func TestCatalogRefreshOutlivesRequestBudget(t *testing.T) {
	var calls atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		time.Sleep(150 * time.Millisecond)
		switch r.URL.Path {
		case "/api/v3/exchangeInfo":
			_, _ = w.Write([]byte(spotCatalog("BTCUSDT")))
		case "/fapi/v1/exchangeInfo":
			_, _ = w.Write([]byte(perpCatalog("ETHUSDT")))
		}
	}))
	defer up.Close()
	c := catalogTestClient(t, up.URL)

	short, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, err := c.Instruments(short, model.MarketSpot); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("首次请求应在等待目录时超时，实际: %v", err)
	}
	// 请求预算结束后后台下载继续完成，下一次请求直接读缓存且不再触网。
	ctx, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	items, err := c.Instruments(ctx, model.MarketSpot)
	if err != nil || len(items) != 1 || items[0].Symbol != "BTCUSDT" {
		t.Fatalf("第二次请求应命中缓存: %+v %v", items, err)
	}
	if calls.Load() != 1 {
		t.Fatalf("请求取消不应重启或中断目录刷新: calls=%d", calls.Load())
	}
}

func TestCatalogStaleWhileRevalidateAndFailureRetention(t *testing.T) {
	var phase atomic.Int32
	refreshStarted := make(chan struct{})
	releaseRefresh := make(chan struct{})
	var calls atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if phase.Load() == 1 {
			close(refreshStarted)
			<-releaseRefresh
			_, _ = w.Write([]byte(spotCatalog("ETHUSDT")))
			return
		}
		if phase.Load() == 2 {
			http.Error(w, "upstream unavailable", http.StatusBadGateway)
			return
		}
		switch r.URL.Path {
		case "/api/v3/exchangeInfo":
			_, _ = w.Write([]byte(spotCatalog("BTCUSDT")))
		case "/fapi/v1/exchangeInfo":
			_, _ = w.Write([]byte(perpCatalog("BTCUSDT")))
		}
	}))
	defer up.Close()
	c := catalogTestClient(t, up.URL)
	c.catalogTTL = 20 * time.Millisecond

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	initial, err := c.Instruments(ctx, model.MarketSpot)
	if err != nil || initial[0].Symbol != "BTCUSDT" {
		t.Fatalf("初始目录 = %+v, %v", initial, err)
	}
	time.Sleep(30 * time.Millisecond)
	phase.Store(1)
	stale, err := c.Instruments(ctx, model.MarketSpot)
	if err != nil || stale[0].Symbol != "BTCUSDT" {
		t.Fatalf("到期时请求应立即返回旧快照: %+v %v", stale, err)
	}
	select {
	case <-refreshStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("到期后未触发后台刷新")
	}
	close(releaseRefresh)
	deadline := time.Now().Add(2 * time.Second)
	for {
		refreshed, err := c.Instruments(ctx, model.MarketSpot)
		if err != nil {
			t.Fatal(err)
		}
		if refreshed[0].Symbol == "ETHUSDT" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("后台刷新结果未生效: %+v", refreshed)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// 刷新失败保留上次成功快照并在重试退避内不重复打上游。
	time.Sleep(30 * time.Millisecond)
	phase.Store(2)
	beforeFailure := calls.Load()
	if _, err := c.Instruments(ctx, model.MarketSpot); err != nil {
		t.Fatalf("刷新失败不应影响已有快照: %v", err)
	}
	time.Sleep(40 * time.Millisecond)
	retained, err := c.Instruments(ctx, model.MarketSpot)
	if err != nil || retained[0].Symbol != "ETHUSDT" {
		t.Fatalf("刷新失败后应保留上次快照: %+v %v", retained, err)
	}
	if calls.Load()-beforeFailure > 1 {
		t.Fatalf("刷新失败后退避内不应重复请求: 新增 %d 次", calls.Load()-beforeFailure)
	}
}

func TestCatalogInitialFailureIsExplicitAndBackedOff(t *testing.T) {
	var calls atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		http.Error(w, "upstream unavailable", http.StatusBadGateway)
	}))
	defer up.Close()
	c := catalogTestClient(t, up.URL)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := c.Instruments(ctx, model.MarketSpot)
	if err == nil || !strings.Contains(err.Error(), "UPSTREAM_UNAVAILABLE") {
		t.Fatalf("首次加载失败应显式返回上游错误: %v", err)
	}
	if _, err := c.Instruments(ctx, model.MarketSpot); err == nil {
		t.Fatal("退避期内应返回已记录的失败")
	}
	if calls.Load() != 1 {
		t.Fatalf("退避期内不应重复请求上游: calls=%d", calls.Load())
	}
}
