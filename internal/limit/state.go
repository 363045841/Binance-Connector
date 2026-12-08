// Package limit 是上游权重预算的准入层与持久化边界。
//
// 每个市场只有一份状态，三个概念固定叫法：
// window（窗口起点）、used（已用权重）、blockedUntil（冷却截止）。
// 本包只做决策与状态，不发请求、不等待；需要等待时返回带 Until 的限流错误。
package limit

import "time"

// Window 是权重预算的窗口长度，与币安 X-MBX-USED-WEIGHT-1M 的统计区间一致。
const Window = time.Minute

// State 是单个市场的限流状态。
// 它是本地估计：已用量以响应头 X-MBX-USED-WEIGHT-1M 为准，窗口起点由本地保守推算。
type State struct {
	WindowStart  time.Time
	Used         int
	BlockedUntil time.Time
}

// advance 处理窗口翻篇与时钟回拨。
// 窗口过期时从 now 重开并清零；起点在未来说明时钟回拨，保留已用量以免透支。
func (s *State) advance(now time.Time) {
	switch {
	case s.WindowStart.IsZero():
		s.WindowStart = now
	case s.WindowStart.After(now):
		s.WindowStart = now
	case !now.Before(s.WindowStart.Add(Window)):
		s.WindowStart = now
		s.Used = 0
	}
}

// restore 用持久化状态初始化内存状态：过期的窗口与冷却一律丢弃。
// 未来的窗口不在恢复阶段修改，交给 advance 在首次准入时按时钟回拨处理。
func restore(state State, now time.Time) State {
	if !state.BlockedUntil.After(now) {
		state.BlockedUntil = time.Time{}
	}
	if state.Used <= 0 || state.WindowStart.IsZero() || !now.Before(state.WindowStart.Add(Window)) {
		return State{BlockedUntil: state.BlockedUntil}
	}
	return state
}
