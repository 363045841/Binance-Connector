// 权重窗口与 429 冷却的跨进程持久化：重启不重置预算，避免频繁起停把上游打爆。
package binance

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// LimitState 是单个市场在某一时刻的权重窗口与冷却；时间用 Unix 毫秒表达。
type LimitState struct {
	Market       string `json:"market"`
	WindowStart  int64  `json:"windowStart"`
	Used         int    `json:"used"`
	BlockedUntil int64  `json:"blockedUntil"`
}

// LimitStore 读写各市场的权重状态；实现可以是文件，也可以是测试替身。
type LimitStore interface {
	Load(market string) (LimitState, bool)
	Save(state LimitState)
}

// FileLimitStore 把全部市场的状态写到同一个 JSON 文件，原子替换避免读到半截内容。
type FileLimitStore struct {
	path   string
	mu     sync.Mutex
	states map[string]LimitState
}

// NewFileLimitStore 读取已有状态；文件缺失或损坏时从空状态开始，不阻断启动。
func NewFileLimitStore(path string) *FileLimitStore {
	store := &FileLimitStore{path: path, states: make(map[string]LimitState)}
	raw, err := os.ReadFile(path)
	if err != nil {
		return store
	}
	var states []LimitState
	if err := json.Unmarshal(raw, &states); err != nil {
		return store
	}
	for _, state := range states {
		if state.Market != "" {
			store.states[state.Market] = state
		}
	}
	return store
}

// Load 返回某个市场上次留下的状态。
func (s *FileLimitStore) Load(market string) (LimitState, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	state, ok := s.states[market]
	return state, ok
}

// Save 更新内存并立刻落盘；写失败只放弃本次持久化，不影响行情链路。
func (s *FileLimitStore) Save(state LimitState) {
	s.mu.Lock()
	s.states[state.Market] = state
	flattened := make([]LimitState, 0, len(s.states))
	for _, item := range s.states {
		flattened = append(flattened, item)
	}
	s.mu.Unlock()
	raw, err := json.Marshal(flattened)
	if err != nil {
		return
	}
	writeAtomically(s.path, raw)
}

// writeAtomically 先写临时文件再改名，避免进程被杀时留下半截 JSON。
func writeAtomically(path string, raw []byte) {
	if path == "" {
		return
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return
	}
	temp, err := os.CreateTemp(dir, "rate-limit-*.json")
	if err != nil {
		return
	}
	name := temp.Name()
	if _, err := temp.Write(raw); err != nil {
		temp.Close()
		os.Remove(name)
		return
	}
	if err := temp.Close(); err != nil {
		os.Remove(name)
		return
	}
	if err := os.Rename(name, path); err != nil {
		os.Remove(name)
	}
}

// limitSaveInterval 限制落盘频率：权重按请求变化，但没必要每次都写文件。
const limitSaveInterval = time.Second
