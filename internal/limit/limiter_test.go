// 本文件验证准入层不等待、按市场隔离、用响应头校准，并且能跨实例恢复。
package limit

import (
	"errors"
	"sync"
	"testing"
	"time"
)

// fakeStore 是 Store 的内存实现，用来观察落盘调用与模拟失败。
type fakeStore struct {
	mu     sync.Mutex
	states map[string]State
	saves  int
	fail   bool
}

func newFakeStore() *fakeStore {
	return &fakeStore{states: make(map[string]State)}
}

func (s *fakeStore) Load(market string) (State, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	state, ok := s.states[market]
	return state, ok
}

func (s *fakeStore) Save(market string, state State) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail {
		return errors.New("磁盘不可写")
	}
	s.states[market] = state
	s.saves++
	return nil
}

// testLimiter 返回使用固定时钟的准入器；调用方可推进 now。
func testLimiter(store Store) (*Limiter, *time.Time) {
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	limiter := New(store)
	limiter.now = func() time.Time { return now }
	return limiter, &now
}

// TestAcquireReservesAndRejects 验证预扣与超预算拒绝，并给出窗口结束时间。
func TestAcquireReservesAndRejects(t *testing.T) {
	limiter, now := testLimiter(nil)

	if err := limiter.Acquire("spot", 2, 4); err != nil {
		t.Fatalf("首次预扣应允许: %v", err)
	}
	if err := limiter.Acquire("spot", 2, 4); err != nil {
		t.Fatalf("预算用尽前应允许: %v", err)
	}
	err := limiter.Acquire("spot", 1, 4)
	var rejected *ErrRateLimited
	if !errors.As(err, &rejected) {
		t.Fatalf("超额应返回限流错误: %v", err)
	}
	if want := now.Add(Window); !rejected.Until.Equal(want) {
		t.Fatalf("Until = %s，期望 %s", rejected.Until, want)
	}
}

// TestAcquireDoesNotSleep 验证准入是即时决策：被拒也会立刻返回。
func TestAcquireDoesNotSleep(t *testing.T) {
	limiter, _ := testLimiter(nil)
	if err := limiter.Acquire("spot", 4, 4); err != nil {
		t.Fatalf("首次预扣应允许: %v", err)
	}

	start := time.Now()
	if err := limiter.Acquire("spot", 1, 4); err == nil {
		t.Fatal("超额应被拒绝")
	}
	if elapsed := time.Since(start); elapsed > 50*time.Millisecond {
		t.Fatalf("准入不应等待，实际耗时 %s", elapsed)
	}
}

// TestAcquireHonorsCooldown 验证冷却期内直接拒绝，并返回冷却截止时间。
func TestAcquireHonorsCooldown(t *testing.T) {
	limiter, now := testLimiter(nil)
	until := now.Add(30 * time.Second)
	limiter.Block("spot", until)

	err := limiter.Acquire("spot", 1, 100)
	var rejected *ErrRateLimited
	if !errors.As(err, &rejected) {
		t.Fatalf("冷却期内应返回限流错误: %v", err)
	}
	if !rejected.Until.Equal(until) {
		t.Fatalf("Until = %s，期望 %s", rejected.Until, until)
	}
}

// TestWindowRolls 验证窗口到期后重新允许请求。
func TestWindowRolls(t *testing.T) {
	limiter, now := testLimiter(nil)
	if err := limiter.Acquire("spot", 4, 4); err != nil {
		t.Fatalf("首次预扣应允许: %v", err)
	}

	*now = now.Add(Window)
	if err := limiter.Acquire("spot", 4, 4); err != nil {
		t.Fatalf("新窗口应允许: %v", err)
	}
}

// TestObserveUsesHeader 验证响应头只抬高已用量，不降低本地估计。
func TestObserveUsesHeader(t *testing.T) {
	limiter, _ := testLimiter(nil)
	limiter.Observe("spot", 3)

	err := limiter.Acquire("spot", 1, 3)
	var rejected *ErrRateLimited
	if !errors.As(err, &rejected) {
		t.Fatalf("响应头校准后应拒绝: %v", err)
	}

	limiter.Observe("spot", 1)
	if err := limiter.Acquire("spot", 1, 4); err != nil {
		t.Fatalf("较小的响应头不应降低已用量: %v", err)
	}
}

// TestBlockOnlyExtends 验证冷却截止只延长不缩短。
func TestBlockOnlyExtends(t *testing.T) {
	limiter, now := testLimiter(nil)
	until := now.Add(30 * time.Second)
	limiter.Block("spot", until)
	limiter.Block("spot", now.Add(10*time.Second))

	err := limiter.Acquire("spot", 1, 100)
	var rejected *ErrRateLimited
	if !errors.As(err, &rejected) {
		t.Fatalf("冷区应生效: %v", err)
	}
	if !rejected.Until.Equal(until) {
		t.Fatalf("Until = %s，期望 %s", rejected.Until, until)
	}
}

// TestExceedsBudget 验证单次请求权重大于预算时返回配置错误。
func TestExceedsBudget(t *testing.T) {
	limiter, _ := testLimiter(nil)
	if err := limiter.Acquire("spot", 5, 4); !errors.Is(err, ErrExceedsBudget) {
		t.Fatalf("应返回 ErrExceedsBudget: %v", err)
	}
}

// TestConcurrentAcquireNeverExceedsBudget 验证并发预扣不会突破预算。
func TestConcurrentAcquireNeverExceedsBudget(t *testing.T) {
	limiter, _ := testLimiter(nil)
	var wg sync.WaitGroup
	var mu sync.Mutex
	allowed := 0
	for index := 0; index < 100; index++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if limiter.Acquire("spot", 1, 10) == nil {
				mu.Lock()
				allowed++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	if allowed != 10 {
		t.Fatalf("允许次数 = %d，期望 10", allowed)
	}
}

// TestStateSurvivesRestart 验证新实例从同一 store 恢复窗口与已用量。
func TestStateSurvivesRestart(t *testing.T) {
	store := newFakeStore()
	first, _ := testLimiter(store)
	if err := first.Acquire("spot", 4, 4); err != nil {
		t.Fatalf("首次预扣应允许: %v", err)
	}
	if err := first.Flush(); err != nil {
		t.Fatal(err)
	}

	second, _ := testLimiter(store)
	err := second.Acquire("spot", 1, 4)
	var rejected *ErrRateLimited
	if !errors.As(err, &rejected) {
		t.Fatalf("重启后应沿用已用权重: %v", err)
	}
}

// TestExpiredWindowIsDropped 验证过期窗口在恢复时被丢弃。
func TestExpiredWindowIsDropped(t *testing.T) {
	store := newFakeStore()
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	store.states["spot"] = State{WindowStart: now.Add(-2 * Window), Used: 4}

	limiter, _ := testLimiter(store)
	if err := limiter.Acquire("spot", 4, 4); err != nil {
		t.Fatalf("过期窗口应允许请求: %v", err)
	}
}

// TestFutureWindowKeepsUsed 验证时钟回拨时不会因为未来窗口卡住一小时。
func TestFutureWindowKeepsUsed(t *testing.T) {
	store := newFakeStore()
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	store.states["spot"] = State{WindowStart: now.Add(10 * time.Minute), Used: 4}

	limiter, _ := testLimiter(store)
	err := limiter.Acquire("spot", 1, 4)
	var rejected *ErrRateLimited
	if !errors.As(err, &rejected) {
		t.Fatalf("已用量应保留并拒绝: %v", err)
	}
	if !rejected.Until.Equal(now.Add(Window)) {
		t.Fatalf("Until = %s，期望 %s", rejected.Until, now.Add(Window))
	}
}

// TestFlushSavesEveryMarket 验证退出冲刷会写入所有访问过的市场。
func TestFlushSavesEveryMarket(t *testing.T) {
	store := newFakeStore()
	limiter, _ := testLimiter(store)
	if err := limiter.Acquire("spot", 1, 10); err != nil {
		t.Fatal(err)
	}
	if err := limiter.Acquire("perp", 1, 10); err != nil {
		t.Fatal(err)
	}
	if err := limiter.Flush(); err != nil {
		t.Fatal(err)
	}

	for _, market := range []string{"spot", "perp"} {
		state, ok := store.Load(market)
		if !ok || state.Used != 1 {
			t.Fatalf("%s 未落盘: %+v", market, state)
		}
	}
}

// TestAcquireAtRestoredBoundary 验证恢复后的已用量与预算边界：刚好够则放行，用尽则拒绝。
func TestAcquireAtRestoredBoundary(t *testing.T) {
	for _, tc := range []struct {
		name    string
		used    int
		allowed bool
	}{
		{"余额刚好够", 1, true},
		{"额度已经用尽", 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newFakeStore()
			now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
			store.states["spot"] = State{WindowStart: now, Used: tc.used}
			limiter, _ := testLimiter(store)

			err := limiter.Acquire("spot", 1, 2)
			if tc.allowed {
				if err != nil {
					t.Fatalf("应放行: %v", err)
				}
				return
			}
			var rejected *ErrRateLimited
			if !errors.As(err, &rejected) {
				t.Fatalf("应拒绝: %v", err)
			}
		})
	}
}

// TestSaveFailureDoesNotBlockRequests 验证落盘失败只记录日志，不影响准入。
func TestSaveFailureDoesNotBlockRequests(t *testing.T) {
	store := newFakeStore()
	store.fail = true
	limiter, _ := testLimiter(store)

	if err := limiter.Acquire("spot", 1, 10); err != nil {
		t.Fatalf("落盘失败不应影响准入: %v", err)
	}
	if err := limiter.Flush(); err == nil {
		t.Fatal("冲刷失败应返回错误")
	}
}
