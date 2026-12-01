// 限流状态持久化：重启沿用上次的权重窗口与 429 冷却。
package binance

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// memoryLimitStore 是 LimitStore 的内存替身，用来观察落盘调用。
type memoryLimitStore struct {
	mu     sync.Mutex
	states map[string]LimitState
	saves  int
}

func newMemoryLimitStore() *memoryLimitStore {
	return &memoryLimitStore{states: make(map[string]LimitState)}
}

func (m *memoryLimitStore) Load(market string) (LimitState, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	state, ok := m.states[market]
	return state, ok
}

func (m *memoryLimitStore) Save(state LimitState) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.states[state.Market] = state
	m.saves++
}

func TestBudgetRestoresWindowAndCooldown(t *testing.T) {
	now := time.Now()
	store := newMemoryLimitStore()
	store.states["perp"] = LimitState{
		Market:       "perp",
		WindowStart:  now.Add(-10 * time.Second).UnixMilli(),
		Used:         900,
		BlockedUntil: now.Add(20 * time.Millisecond).UnixMilli(),
	}

	limit := &budget{market: "perp", store: store}
	limit.restore()

	if limit.used != 900 {
		t.Fatalf("恢复已用权重失败: %d", limit.used)
	}
	if limit.blockedUntil.IsZero() {
		t.Fatal("恢复冷却时间失败")
	}
	start := time.Now()
	if err := limit.wait(context.Background(), 10, 2400); err != nil {
		t.Fatalf("等待预算失败: %v", err)
	}
	if elapsed := time.Since(start); elapsed < 15*time.Millisecond {
		t.Fatalf("冷却期内没有等待: %v", elapsed)
	}
	if limit.used != 910 {
		t.Fatalf("预留后权重不正确: %d", limit.used)
	}
}

func TestBudgetDropsExpiredWindow(t *testing.T) {
	store := newMemoryLimitStore()
	store.states["spot"] = LimitState{
		Market:      "spot",
		WindowStart: time.Now().Add(-2 * time.Minute).UnixMilli(),
		Used:        1000,
	}

	limit := &budget{market: "spot", store: store}
	limit.restore()

	if limit.used != 0 {
		t.Fatalf("过期窗口应清零，实际 %d", limit.used)
	}
	if !limit.blockedUntil.IsZero() {
		t.Fatal("过期冷却应丢弃")
	}
}

func TestBudgetPersistsUsage(t *testing.T) {
	store := newMemoryLimitStore()
	limit := &budget{market: "perp", store: store}

	if err := limit.wait(context.Background(), 42, 2400); err != nil {
		t.Fatalf("等待预算失败: %v", err)
	}

	state, ok := store.Load("perp")
	if !ok {
		t.Fatal("预留后没有落盘")
	}
	if state.Used != 42 {
		t.Fatalf("落盘权重不正确: %d", state.Used)
	}
}

func TestBudgetThrottlesSaves(t *testing.T) {
	store := newMemoryLimitStore()
	limit := &budget{market: "perp", store: store}

	for index := 0; index < 5; index++ {
		if err := limit.wait(context.Background(), 1, 2400); err != nil {
			t.Fatalf("等待预算失败: %v", err)
		}
	}

	if store.saves != 1 {
		t.Fatalf("同一秒内应只落盘一次，实际 %d", store.saves)
	}
}

func TestFileLimitStoreRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rate-limit.json")
	store := NewFileLimitStore(path)
	state := LimitState{Market: "perp", WindowStart: 1, Used: 7, BlockedUntil: 2}

	store.Save(state)

	reloaded := NewFileLimitStore(path)
	restored, ok := reloaded.Load("perp")
	if !ok {
		t.Fatal("重新加载后没有该市场状态")
	}
	if restored != state {
		t.Fatalf("状态不一致: %+v", restored)
	}
}

func TestFileLimitStoreIgnoresBrokenFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rate-limit.json")
	if err := os.WriteFile(path, []byte("{ 不是 JSON"), 0o644); err != nil {
		t.Fatalf("写坏文件失败: %v", err)
	}

	store := NewFileLimitStore(path)

	if _, ok := store.Load("perp"); ok {
		t.Fatal("损坏文件不应带出状态")
	}
}
