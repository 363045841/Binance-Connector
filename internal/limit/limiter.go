// 本文件实现准入层：按市场维护窗口与冷却，只回答“现在能不能发”。
package limit

import (
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// ErrExceedsBudget 表示单次请求权重大于配置的分钟预算，属于配置错误而不是限流。
var ErrExceedsBudget = errors.New("请求权重超过分钟预算")

// saveInterval 是常态落盘节流；冷却落盘不受它限制。
const saveInterval = time.Second

// ErrRateLimited 表示当前市场不能发送请求；Until 是本地估计的下一次可发送时间。
type ErrRateLimited struct {
	Market string
	Until  time.Time
}

// Error 实现 error 接口，错误信息只用于日志与诊断。
func (e *ErrRateLimited) Error() string {
	return fmt.Sprintf("%s 市场本地限流，等待至 %s", e.Market, e.Until.Format(time.RFC3339))
}

// RetryAfter 返回距离 Until 的等待时间。
// 不足一秒时按一秒返回，避免下游输出 Retry-After: 0。
func (e *ErrRateLimited) RetryAfter(now time.Time) time.Duration {
	if wait := e.Until.Sub(now); wait > time.Second {
		return wait
	}
	return time.Second
}

// Limiter 是全部市场的准入器；每个市场一把锁，市场之间互不阻塞。
type Limiter struct {
	mu      sync.Mutex
	markets map[string]*marketState
	store   Store
	now     func() time.Time
}

// marketState 是单个市场的状态与落盘节流记录；mu 保护 state。
type marketState struct {
	name      string
	mu        sync.Mutex
	state     State
	lastSaved time.Time
}

// New 创建准入器；store 为 nil 时只保存在内存（测试与关闭持久化时使用）。
func New(store Store) *Limiter {
	return &Limiter{markets: make(map[string]*marketState), store: store, now: time.Now}
}

// stateFor 返回市场状态，第一次访问时从 store 恢复。
func (l *Limiter) stateFor(market string) *marketState {
	l.mu.Lock()
	defer l.mu.Unlock()
	if existing, ok := l.markets[market]; ok {
		return existing
	}
	item := &marketState{name: market}
	if l.store != nil {
		if state, ok := l.store.Load(market); ok {
			item.state = restore(state, l.now())
		}
	}
	l.markets[market] = item
	return item
}

// Acquire 预留一次请求的权重。
// 允许时直接返回；冷却中或预算不足时返回 *ErrRateLimited，不等待、不睡眠。
func (l *Limiter) Acquire(market string, weight, budget int) error {
	if weight <= 0 || budget <= 0 || weight > budget {
		return ErrExceedsBudget
	}
	item := l.stateFor(market)
	now := l.now()
	item.mu.Lock()
	defer item.mu.Unlock()
	item.state.advance(now)
	if item.state.BlockedUntil.After(now) {
		return &ErrRateLimited{Market: market, Until: item.state.BlockedUntil}
	}
	if item.state.Used+weight > budget {
		return &ErrRateLimited{Market: market, Until: item.state.WindowStart.Add(Window)}
	}
	item.state.Used += weight
	l.save(item, now, false)
	return nil
}

// Observe 用响应头 X-MBX-USED-WEIGHT-1M 校准已用权重。
// 本地预扣与并发在途请求可能让本地估计偏低，因此只接受更大的值。
func (l *Limiter) Observe(market string, used int) {
	if used < 0 {
		return
	}
	item := l.stateFor(market)
	now := l.now()
	item.mu.Lock()
	defer item.mu.Unlock()
	item.state.advance(now)
	if used > item.state.Used {
		item.state.Used = used
	}
	l.save(item, now, false)
}

// Block 记录上游 429/418 给出的冷却截止；只延长，不缩短。
func (l *Limiter) Block(market string, until time.Time) {
	item := l.stateFor(market)
	now := l.now()
	item.mu.Lock()
	defer item.mu.Unlock()
	if until.After(item.state.BlockedUntil) {
		item.state.BlockedUntil = until
	}
	l.save(item, now, true)
}

// Flush 把所有市场状态写入 store；进程正常退出时调用，Windows 强杀时不会执行。
func (l *Limiter) Flush() error {
	l.mu.Lock()
	items := make([]*marketState, 0, len(l.markets))
	for _, item := range l.markets {
		items = append(items, item)
	}
	l.mu.Unlock()
	if l.store == nil {
		return nil
	}
	var problems []error
	for _, item := range items {
		item.mu.Lock()
		if err := l.store.Save(item.name, item.state); err != nil {
			problems = append(problems, err)
		}
		item.mu.Unlock()
	}
	return errors.Join(problems...)
}

// save 按节流写盘；调用方必须持有 item.mu，保证同一市场的写入顺序。
func (l *Limiter) save(item *marketState, now time.Time, force bool) {
	if l.store == nil {
		return
	}
	if !force && now.Sub(item.lastSaved) < saveInterval {
		return
	}
	item.lastSaved = now
	if err := l.store.Save(item.name, item.state); err != nil {
		slog.Warn("限流状态写入失败", "market", item.name, "error", err)
	}
}
