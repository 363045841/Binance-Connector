// 本文件验证本地准入与上游 429 走同一套错误语义，并且状态能跨客户端实例恢复。
package binance

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"binanceconnector/internal/config"
	"binanceconnector/internal/limit"
	"binanceconnector/internal/model"
	"binanceconnector/internal/protocol"
)

// memoryLimitStore 是 limit.Store 的内存实现，模拟重启后仍存在的账本。
type memoryLimitStore struct {
	mu     sync.Mutex
	states map[string]limit.State
}

func newMemoryLimitStore() *memoryLimitStore {
	return &memoryLimitStore{states: make(map[string]limit.State)}
}

func (s *memoryLimitStore) Load(market string) (limit.State, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	state, ok := s.states[market]
	return state, ok
}

func (s *memoryLimitStore) Save(market string, state limit.State) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.states[market] = state
	return nil
}

// withBudget 覆盖单个市场的分钟预算。
func withBudget(s config.Settings, market string, budget int) config.Settings {
	return withMarket(s, market, func(m *config.MarketSettings) { m.WeightPerMinute = budget })
}

// pingServer 返回记录命中次数的 Ping 上游；header 为空时不带权重头。
func pingServer(t *testing.T, status int, header, body string) (*httptest.Server, *int32) {
	t.Helper()
	var hits int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		if header != "" {
			w.Header().Set("X-MBX-USED-WEIGHT-1M", header)
		}
		if status != 0 {
			w.WriteHeader(status)
		}
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)
	return server, &hits
}

// TestLocalRateLimitReturnsRateLimitedError 验证本地预算用尽时不再访问上游，而是返回 429 语义。
func TestLocalRateLimitReturnsRateLimitedError(t *testing.T) {
	up, hits := pingServer(t, 0, "", `{}`)
	s := withREST(withBudget(settingsForTest(t), model.MarketSpot, 1), model.MarketSpot, up.URL)
	client := New(s, nil)
	defer client.Close()

	if err := client.Ping(context.Background(), model.MarketSpot); err != nil {
		t.Fatalf("首次请求应允许: %v", err)
	}
	err := client.Ping(context.Background(), model.MarketSpot)
	var remote *protocol.Error
	if !errors.As(err, &remote) {
		t.Fatalf("应返回限流错误: %v", err)
	}
	if remote.Code != protocol.RateLimited {
		t.Fatalf("错误码不正确: %+v", remote)
	}
	if remote.RetryAfter <= 0 {
		t.Fatalf("RetryAfter 必须为正: %v", remote.RetryAfter)
	}
	if got := atomic.LoadInt32(hits); got != 1 {
		t.Fatalf("被拒绝的请求不应访问上游，命中 %d 次", got)
	}
}

// TestUsedWeightHeaderCalibratesBudget 验证响应头抬高已用量后立即生效。
func TestUsedWeightHeaderCalibratesBudget(t *testing.T) {
	up, hits := pingServer(t, 0, "2", `{}`)
	s := withREST(withBudget(settingsForTest(t), model.MarketSpot, 2), model.MarketSpot, up.URL)
	client := New(s, nil)
	defer client.Close()

	if err := client.Ping(context.Background(), model.MarketSpot); err != nil {
		t.Fatalf("首次请求应允许: %v", err)
	}
	if err := client.Ping(context.Background(), model.MarketSpot); err == nil {
		t.Fatal("响应头校准后应拒绝")
	}
	if got := atomic.LoadInt32(hits); got != 1 {
		t.Fatalf("校准后的拒绝不应访问上游，命中 %d 次", got)
	}
}

// TestWindowSurvivesRestart 验证窗口与已用量跨客户端实例保留。
func TestWindowSurvivesRestart(t *testing.T) {
	up, hits := pingServer(t, 0, "", `{}`)
	s := withREST(withBudget(settingsForTest(t), model.MarketSpot, 1), model.MarketSpot, up.URL)
	store := newMemoryLimitStore()

	first := New(s, store)
	if err := first.Ping(context.Background(), model.MarketSpot); err != nil {
		t.Fatalf("首次请求应允许: %v", err)
	}
	first.Close()

	second := New(s, store)
	defer second.Close()
	var remote *protocol.Error
	if err := second.Ping(context.Background(), model.MarketSpot); !errors.As(err, &remote) || remote.Code != "RATE_LIMITED" {
		t.Fatalf("重启后应沿用窗口: %v", err)
	}
	if got := atomic.LoadInt32(hits); got != 1 {
		t.Fatalf("重启后的拒绝不应访问上游，命中 %d 次", got)
	}
}

// TestWindowSurvivesRestartWithFileStore 用真实文件验证：进程重启后账本仍在磁盘上。
func TestWindowSurvivesRestartWithFileStore(t *testing.T) {
	up, hits := pingServer(t, 0, "", `{}`)
	s := withREST(withBudget(settingsForTest(t), model.MarketSpot, 1), model.MarketSpot, up.URL)
	path := filepath.Join(t.TempDir(), "rate-limit.json")

	first := New(s, limit.OpenFileStore(path))
	if err := first.Ping(context.Background(), model.MarketSpot); err != nil {
		t.Fatalf("首次请求应允许: %v", err)
	}
	first.Close()

	second := New(s, limit.OpenFileStore(path))
	defer second.Close()
	var remote *protocol.Error
	if err := second.Ping(context.Background(), model.MarketSpot); !errors.As(err, &remote) || remote.Code != "RATE_LIMITED" {
		t.Fatalf("重启后应沿用窗口: %v", err)
	}
	if got := atomic.LoadInt32(hits); got != 1 {
		t.Fatalf("重启后的拒绝不应访问上游，命中 %d 次", got)
	}
}

// TestCooldownSurvivesRestart 验证上游 429 的冷却跨实例生效。
func TestCooldownSurvivesRestart(t *testing.T) {
	var hits int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.Header().Set("Retry-After", "2")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"code":-1003,"msg":"too many requests"}`))
	}))
	defer up.Close()
	s := withREST(settingsForTest(t), model.MarketSpot, up.URL)
	store := newMemoryLimitStore()

	first := New(s, store)
	if err := first.Ping(context.Background(), model.MarketSpot); err == nil {
		t.Fatal("上游 429 应返回错误")
	}
	first.Close()

	second := New(s, store)
	defer second.Close()
	var remote *protocol.Error
	err := second.Ping(context.Background(), model.MarketSpot)
	if !errors.As(err, &remote) || remote.Code != "RATE_LIMITED" {
		t.Fatalf("重启后应沿用冷却: %v", err)
	}
	if remote.RetryAfter <= 0 {
		t.Fatalf("冷却应带正的重试时间: %v", remote.RetryAfter)
	}
	if got := atomic.LoadInt32(&hits); got != 1 {
		t.Fatalf("冷却期内不应访问上游，命中 %d 次", got)
	}
}

// TestExpiredWindowAllowsRequest 验证过期窗口不会阻止新请求。
func TestExpiredWindowAllowsRequest(t *testing.T) {
	up, hits := pingServer(t, 0, "", `{}`)
	s := withREST(withBudget(settingsForTest(t), model.MarketSpot, 1), model.MarketSpot, up.URL)
	store := newMemoryLimitStore()
	store.states[model.MarketSpot] = limit.State{WindowStart: time.Now().Add(-2 * limit.Window), Used: 10}

	client := New(s, store)
	defer client.Close()
	if err := client.Ping(context.Background(), model.MarketSpot); err != nil {
		t.Fatalf("过期窗口应允许请求: %v", err)
	}
	if got := atomic.LoadInt32(hits); got != 1 {
		t.Fatalf("命中 %d 次，期望 1", got)
	}
}

// TestCooldownBlocksBeforeUpstream 验证冷却在发请求之前就生效。
func TestCooldownBlocksBeforeUpstream(t *testing.T) {
	up, hits := pingServer(t, 0, "", `{}`)
	s := withREST(settingsForTest(t), model.MarketSpot, up.URL)
	store := newMemoryLimitStore()
	store.states[model.MarketSpot] = limit.State{BlockedUntil: time.Now().Add(30 * time.Second)}

	client := New(s, store)
	defer client.Close()
	var remote *protocol.Error
	if err := client.Ping(context.Background(), model.MarketSpot); !errors.As(err, &remote) || remote.Code != "RATE_LIMITED" {
		t.Fatalf("冷却期内应拒绝: %v", err)
	}
	if got := atomic.LoadInt32(hits); got != 0 {
		t.Fatalf("冷却期内不应访问上游，命中 %d 次", got)
	}
}

// TestRestoredLowUsageAllowsRequest 验证恢复一个远未用完的窗口不会误触发限流。
func TestRestoredLowUsageAllowsRequest(t *testing.T) {
	up, hits := pingServer(t, 0, "", `{}`)
	s := withREST(withBudget(settingsForTest(t), model.MarketSpot, 1200), model.MarketSpot, up.URL)
	store := newMemoryLimitStore()
	store.states[model.MarketSpot] = limit.State{WindowStart: time.Now(), Used: 100}

	client := New(s, store)
	defer client.Close()
	if err := client.Ping(context.Background(), model.MarketSpot); err != nil {
		t.Fatalf("恢复后仍有余额应放行: %v", err)
	}
	if got := atomic.LoadInt32(hits); got != 1 {
		t.Fatalf("命中 %d 次，期望 1", got)
	}
}

// TestRestoredBudgetBoundary 验证恢复后已用量与预算的边界判断。
func TestRestoredBudgetBoundary(t *testing.T) {
	for _, tc := range []struct {
		name    string
		used    int
		allowed bool
	}{
		{"余额刚好够", 1, true},
		{"额度已经用尽", 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			up, hits := pingServer(t, 0, "", `{}`)
			s := withREST(withBudget(settingsForTest(t), model.MarketSpot, 2), model.MarketSpot, up.URL)
			store := newMemoryLimitStore()
			store.states[model.MarketSpot] = limit.State{WindowStart: time.Now(), Used: tc.used}

			client := New(s, store)
			defer client.Close()
			err := client.Ping(context.Background(), model.MarketSpot)
			if tc.allowed {
				if err != nil {
					t.Fatalf("应放行: %v", err)
				}
				if got := atomic.LoadInt32(hits); got != 1 {
					t.Fatalf("命中 %d 次，期望 1", got)
				}
				return
			}
			var remote *protocol.Error
			if !errors.As(err, &remote) || remote.Code != "RATE_LIMITED" {
				t.Fatalf("应拒绝: %v", err)
			}
			if got := atomic.LoadInt32(hits); got != 0 {
				t.Fatalf("被拒绝的请求不应访问上游，命中 %d 次", got)
			}
		})
	}
}

// TestMissingStateFileAllowsRequest 验证首次启动没有状态文件时请求照常放行，并在之后生成文件。
func TestMissingStateFileAllowsRequest(t *testing.T) {
	up, hits := pingServer(t, 0, "", `{}`)
	s := withREST(withBudget(settingsForTest(t), model.MarketSpot, 1), model.MarketSpot, up.URL)
	path := filepath.Join(t.TempDir(), "rate-limit.json")

	client := New(s, limit.OpenFileStore(path))
	if err := client.Ping(context.Background(), model.MarketSpot); err != nil {
		t.Fatalf("缺少状态文件不应阻断请求: %v", err)
	}
	client.Close()
	if got := atomic.LoadInt32(hits); got != 1 {
		t.Fatalf("命中 %d 次，期望 1", got)
	}
	state, ok := limit.OpenFileStore(path).Load(model.MarketSpot)
	if !ok || state.Used != 1 {
		t.Fatalf("首次请求后应生成状态文件: %+v", state)
	}
}

// TestCorruptStateFileAllowsRequest 验证损坏的状态文件不阻断请求，并被新的状态覆盖。
func TestCorruptStateFileAllowsRequest(t *testing.T) {
	up, hits := pingServer(t, 0, "", `{}`)
	s := withREST(withBudget(settingsForTest(t), model.MarketSpot, 1), model.MarketSpot, up.URL)
	path := filepath.Join(t.TempDir(), "rate-limit.json")
	if err := os.WriteFile(path, []byte("{ 不是 JSON"), 0o644); err != nil {
		t.Fatal(err)
	}

	client := New(s, limit.OpenFileStore(path))
	if err := client.Ping(context.Background(), model.MarketSpot); err != nil {
		t.Fatalf("损坏状态不应阻断请求: %v", err)
	}
	client.Close()
	if got := atomic.LoadInt32(hits); got != 1 {
		t.Fatalf("命中 %d 次，期望 1", got)
	}
	state, ok := limit.OpenFileStore(path).Load(model.MarketSpot)
	if !ok || state.Used != 1 {
		t.Fatalf("请求后应写入新状态: %+v", state)
	}
}

// TestExpiredCooldownAllowsRequest 验证已过期的冷却不会阻止新请求。
func TestExpiredCooldownAllowsRequest(t *testing.T) {
	up, hits := pingServer(t, 0, "", `{}`)
	s := withREST(withBudget(settingsForTest(t), model.MarketSpot, 1), model.MarketSpot, up.URL)
	store := newMemoryLimitStore()
	store.states[model.MarketSpot] = limit.State{BlockedUntil: time.Now().Add(-time.Minute)}

	client := New(s, store)
	defer client.Close()
	if err := client.Ping(context.Background(), model.MarketSpot); err != nil {
		t.Fatalf("过期冷却应放行: %v", err)
	}
	if got := atomic.LoadInt32(hits); got != 1 {
		t.Fatalf("命中 %d 次，期望 1", got)
	}
}

// TestFutureWindowWithRoomAllowsRequest 验证时钟回拨导致的未来窗口不会被等一小时，
// 同时已用量仍然保留。
func TestFutureWindowWithRoomAllowsRequest(t *testing.T) {
	up, hits := pingServer(t, 0, "", `{}`)
	s := withREST(withBudget(settingsForTest(t), model.MarketSpot, 2), model.MarketSpot, up.URL)
	store := newMemoryLimitStore()
	store.states[model.MarketSpot] = limit.State{WindowStart: time.Now().Add(10 * time.Minute), Used: 1}

	client := New(s, store)
	defer client.Close()
	if err := client.Ping(context.Background(), model.MarketSpot); err != nil {
		t.Fatalf("未来窗口应被拉回现在并放行: %v", err)
	}
	var remote *protocol.Error
	if err := client.Ping(context.Background(), model.MarketSpot); !errors.As(err, &remote) || remote.Code != "RATE_LIMITED" {
		t.Fatalf("已用量应保留并在下次拒绝: %v", err)
	}
	if got := atomic.LoadInt32(hits); got != 1 {
		t.Fatalf("命中 %d 次，期望 1", got)
	}
}
