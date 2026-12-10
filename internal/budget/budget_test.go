// 本文件验证请求预算与进程级重试令牌桶的上界行为。
package budget

import (
	"context"
	"testing"
	"time"
)

// TestTakeRetryConsumesSingleToken 验证一次请求只有一张重试令牌。
func TestTakeRetryConsumesSingleToken(t *testing.T) {
	ctx, scope, cancel := Start(context.Background(), 500*time.Millisecond)
	defer cancel()
	if FromContext(ctx) != scope {
		t.Fatal("预算必须能从 context 取回")
	}
	if !scope.TakeRetry(10 * time.Millisecond) {
		t.Fatal("首次重试应被允许")
	}
	if scope.TakeRetry(10 * time.Millisecond) {
		t.Fatal("同一请求不应获得第二次重试")
	}
	if scope.Retries() != 1 {
		t.Fatalf("重试次数 = %d", scope.Retries())
	}
}

// TestTakeRetryRespectsRemainingTime 验证剩余预算装不下退避时拒绝重试。
func TestTakeRetryRespectsRemainingTime(t *testing.T) {
	_, scope, cancel := Start(context.Background(), 20*time.Millisecond)
	defer cancel()
	if scope.TakeRetry(500 * time.Millisecond) {
		t.Fatal("剩余预算不足时必须拒绝重试")
	}
	if scope.Retries() != 0 {
		t.Fatal("被拒绝的重试不应计数")
	}
}

// TestRetryBudgetRatioAndCapacity 验证令牌桶的初始下限、消耗与容量上限。
func TestRetryBudgetRatioAndCapacity(t *testing.T) {
	b := NewRetryBudget()
	for i := 0; i < 5; i++ {
		if !b.Take() {
			t.Fatalf("低流量下限应允许第 %d 次重试", i+1)
		}
	}
	if b.Take() {
		t.Fatal("令牌耗尽后必须拒绝重试")
	}
	for i := 0; i < 200; i++ {
		b.Deposit()
	}
	if got := b.Tokens(); got != 20 {
		t.Fatalf("令牌上限 = %v，期望 20", got)
	}
}
