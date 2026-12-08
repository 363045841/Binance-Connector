// 本文件实现限流状态的持久化边界：Store 决定状态如何落盘，限流逻辑不感知文件。
package limit

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Store 持久化各市场的 State；实现可以是文件，也可以是测试替身。
type Store interface {
	Load(market string) (State, bool)
	Save(market string, state State) error
}

// fileVersion 是状态文件格式版本；不认识的版本按空状态启动。
const fileVersion = 1

// FileStore 把所有市场写进同一个 JSON 文件。
// 写入在单把锁内完成“合并 + 序列化 + 原子替换”，因此不会出现旧快照覆盖新状态。
type FileStore struct {
	path   string
	mu     sync.Mutex
	states map[string]State
}

// OpenFileStore 读取已有状态。
// 文件缺失或损坏时返回空状态并记录日志：本地状态只是估计值，
// 首次上游响应会用 X-MBX-USED-WEIGHT-1M 校准，不阻断启动。
func OpenFileStore(path string) *FileStore {
	store := &FileStore{path: path, states: make(map[string]State)}
	raw, err := os.ReadFile(path)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			slog.Warn("限流状态文件读取失败，按空状态启动", "path", path, "error", err)
		}
		return store
	}
	var file stateFile
	if err := json.Unmarshal(raw, &file); err != nil || file.Version != fileVersion {
		slog.Warn("限流状态文件损坏或版本不符，按空状态启动", "path", path)
		return store
	}
	for market, record := range file.Markets {
		store.states[market] = record.state()
	}
	return store
}

// Load 返回某个市场上次留下的状态。
func (s *FileStore) Load(market string) (State, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	state, ok := s.states[market]
	return state, ok
}

// Save 更新内存并原子落盘；失败时返回错误，由调用方记录并继续服务。
func (s *FileStore) Save(market string, state State) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.states[market] = state
	file := stateFile{Version: fileVersion, Markets: make(map[string]marketRecord, len(s.states))}
	for name, value := range s.states {
		file.Markets[name] = newMarketRecord(value)
	}
	raw, err := json.Marshal(file)
	if err != nil {
		return fmt.Errorf("编码限流状态: %w", err)
	}
	if err := writeAtomically(s.path, raw); err != nil {
		return fmt.Errorf("写入限流状态: %w", err)
	}
	return nil
}

// stateFile 是磁盘格式：市场用对象键，时间用 Unix 毫秒（与仓库其余时间字段一致）。
type stateFile struct {
	Version int                     `json:"version"`
	Markets map[string]marketRecord `json:"markets"`
}

// marketRecord 是单个市场的磁盘表示。
type marketRecord struct {
	WindowStart  int64 `json:"windowStart"`
	Used         int   `json:"used"`
	BlockedUntil int64 `json:"blockedUntil"`
}

// newMarketRecord 把内存状态转成磁盘表示。
func newMarketRecord(state State) marketRecord {
	return marketRecord{
		WindowStart:  unixMillis(state.WindowStart),
		Used:         state.Used,
		BlockedUntil: unixMillis(state.BlockedUntil),
	}
}

// state 把磁盘表示还原成内存状态。
func (r marketRecord) state() State {
	return State{
		WindowStart:  fromUnixMillis(r.WindowStart),
		Used:         r.Used,
		BlockedUntil: fromUnixMillis(r.BlockedUntil),
	}
}

// unixMillis 把时间转成毫秒；零值写成 0，避免把纪元写进状态文件。
func unixMillis(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMilli()
}

// fromUnixMillis 把毫秒还原成时间；0 与负数都视为零值。
func fromUnixMillis(ms int64) time.Time {
	if ms <= 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms)
}

// writeAtomically 先写临时文件、刷盘，再改名替换，避免进程被杀时留下半截 JSON。
func writeAtomically(path string, raw []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	temp, err := os.CreateTemp(dir, ".rate-limit-*.json")
	if err != nil {
		return err
	}
	name := temp.Name()
	if _, err := temp.Write(raw); err != nil {
		temp.Close()
		os.Remove(name)
		return err
	}
	if err := temp.Sync(); err != nil {
		temp.Close()
		os.Remove(name)
		return err
	}
	if err := temp.Close(); err != nil {
		os.Remove(name)
		return err
	}
	if err := os.Rename(name, path); err != nil {
		os.Remove(name)
		return err
	}
	return nil
}
