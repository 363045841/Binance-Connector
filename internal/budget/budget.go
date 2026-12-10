// Package budget 是一次用户请求的时间与重试预算的唯一持有者。
// 入口发一个 deadline，所有下游调用只读取剩余时间；重试必须从同一份预算里扣，
// 不允许任何包自己再设定时器或按调用次数叠加等待。
package budget

import (
	"context"
	"sync"
	"time"
)

// Header 是调用方可选的剩余预算声明（毫秒）；只会缩小服务端预算，不会放大。
const Header = "X-Request-Timeout-Ms"

// Class 是请求的时间档位；不同档位对应不同的合法耗时，但同一档只有一个数。
type Class string

const (
	// Interactive 覆盖 K 线、成交分页、盘口、探针等交互请求。
	Interactive Class = "interactive"
	// Range 覆盖按时间范围扫描的成交与足迹请求。
	Range Class = "range"
	// Archive 覆盖历史归档下载与流式读取。
	Archive Class = "archive"
)

// Limits 是各档位的最大时长；由 config 从环境变量填充。
type Limits struct {
	Interactive time.Duration
	Range       time.Duration
	Archive     time.Duration
}

// For 返回指定档位的预算；未知档位按交互处理。
func (l Limits) For(class Class) time.Duration {
	switch class {
	case Range:
		return l.Range
	case Archive:
		return l.Archive
	default:
		return l.Interactive
	}
}

// Scope 绑定在一次请求的 context 上，记录截止时间与已经用掉的重试令牌。
type Scope struct {
	deadline time.Time
	mu       sync.Mutex
	tokens   int
	retries  int
}

type scopeKey struct{}

// Start 为一次请求创建预算 context；调用方必须 defer cancel。
func Start(parent context.Context, limit time.Duration) (context.Context, *Scope, context.CancelFunc) {
	if limit <= 0 {
		limit = time.Nanosecond
	}
	ctx, cancel := context.WithTimeout(parent, limit)
	deadline, _ := ctx.Deadline()
	scope := &Scope{deadline: deadline, tokens: 1}
	return context.WithValue(ctx, scopeKey{}, scope), scope, cancel
}

// FromContext 取出当前请求的预算；没有预算说明调用方不是请求入口，禁止重试。
func FromContext(ctx context.Context) *Scope {
	scope, _ := ctx.Value(scopeKey{}).(*Scope)
	return scope
}

// Remaining 返回当前剩余预算。
func (s *Scope) Remaining() time.Duration { return time.Until(s.deadline) }

// TakeRetry 在预算允许时扣掉一次重试；等待时间与后续最小尝试时间都必须能装下。
func (s *Scope) TakeRetry(wait time.Duration) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tokens <= 0 {
		return false
	}
	if s.Remaining() < wait+100*time.Millisecond {
		return false
	}
	s.tokens--
	s.retries++
	return true
}

// Retries 返回本次请求已经用掉的重试次数，供日志与测试读取。
func (s *Scope) Retries() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.retries
}

// RetryBudget 是进程级重试令牌桶：每次真实请求存入比例，每次重试消耗一个令牌。
// 这样上游故障时整进程的重试量有上界，不会因为并发请求各自重试而放大。
type RetryBudget struct {
	mu       sync.Mutex
	tokens   float64
	ratio    float64
	capacity float64
}

// NewRetryBudget 返回默认令牌桶：约 20% 的请求可被重试，低流量至少保留 5 次。
func NewRetryBudget() *RetryBudget {
	return &RetryBudget{tokens: 5, ratio: 0.2, capacity: 20}
}

// Deposit 在每次真实上游请求前调用，按比例补充重试额度。
func (b *RetryBudget) Deposit() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.tokens += b.ratio
	if b.tokens > b.capacity {
		b.tokens = b.capacity
	}
}

// Available 判断是否还有重试额度；用于在消耗每请求令牌前先确认全局预算。
func (b *RetryBudget) Available() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.tokens >= 1
}

// Take 尝试消耗一个重试令牌；额度不足时拒绝重试。
func (b *RetryBudget) Take() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// Tokens 返回当前令牌数，供测试断言。
func (b *RetryBudget) Tokens() float64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.tokens
}
