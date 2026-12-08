// 本文件验证状态迁移：窗口翻篇、时钟回拨，以及持久化状态恢复时的过期丢弃。
package limit

import (
	"testing"
	"time"
)

// TestAdvanceRollsWindow 验证窗口到期后从当前时间重开并清零。
func TestAdvanceRollsWindow(t *testing.T) {
	start := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	state := State{WindowStart: start, Used: 40}

	state.advance(start.Add(Window - time.Second))
	if state.Used != 40 || !state.WindowStart.Equal(start) {
		t.Fatalf("窗口未到期不应变化: %+v", state)
	}

	state.advance(start.Add(Window))
	if state.Used != 0 || !state.WindowStart.Equal(start.Add(Window)) {
		t.Fatalf("窗口到期应清零并重开: %+v", state)
	}
}

// TestAdvanceTrimsFutureWindow 验证时钟回拨时窗口起点被拉回现在，但已用量保留。
func TestAdvanceTrimsFutureWindow(t *testing.T) {
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	state := State{WindowStart: now.Add(10 * time.Minute), Used: 120}

	state.advance(now)

	if !state.WindowStart.Equal(now) {
		t.Fatalf("未来窗口应被拉回现在: %+v", state)
	}
	if state.Used != 120 {
		t.Fatalf("时钟回拨不应清零已用量: %+v", state)
	}
}

// TestRestoreDropsExpiredState 验证过期的窗口与冷却都不会被恢复。
func TestRestoreDropsExpiredState(t *testing.T) {
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	restored := restore(State{
		WindowStart:  now.Add(-2 * Window),
		Used:         240,
		BlockedUntil: now.Add(-time.Second),
	}, now)

	if restored.Used != 0 || !restored.WindowStart.IsZero() || !restored.BlockedUntil.IsZero() {
		t.Fatalf("过期状态应被丢弃: %+v", restored)
	}
}

// TestRestoreKeepsValidState 验证未过期的窗口与冷却原样恢复。
func TestRestoreKeepsValidState(t *testing.T) {
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	window := now.Add(-10 * time.Second)
	blocked := now.Add(30 * time.Second)
	restored := restore(State{WindowStart: window, Used: 80, BlockedUntil: blocked}, now)

	if !restored.WindowStart.Equal(window) || restored.Used != 80 || !restored.BlockedUntil.Equal(blocked) {
		t.Fatalf("有效状态应原样恢复: %+v", restored)
	}
}
