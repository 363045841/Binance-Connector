// 本文件验证文件持久化：格式、原子写、并发合并，以及损坏文件的处理。
package limit

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// millis 返回毫秒精度的时间，避免 State 往返比较时的纳秒差异。
func millis(value int64) time.Time { return time.UnixMilli(value) }

// TestFileStoreRoundTrip 验证两个市场的状态写入后能原样读回。
func TestFileStoreRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rate-limit.json")
	store := OpenFileStore(path)
	spot := State{WindowStart: millis(1_800_000_000_000), Used: 42, BlockedUntil: millis(1_800_000_030_000)}
	perp := State{WindowStart: millis(1_800_000_060_000), Used: 7}

	if err := store.Save("spot", spot); err != nil {
		t.Fatal(err)
	}
	if err := store.Save("perp", perp); err != nil {
		t.Fatal(err)
	}

	reloaded := OpenFileStore(path)
	for market, want := range map[string]State{"spot": spot, "perp": perp} {
		got, ok := reloaded.Load(market)
		if !ok {
			t.Fatalf("重新加载后缺少 %s", market)
		}
		if !got.WindowStart.Equal(want.WindowStart) || got.Used != want.Used || !got.BlockedUntil.Equal(want.BlockedUntil) {
			t.Fatalf("%s 状态不一致: %+v", market, got)
		}
	}
}

// TestFileStoreFormat 验证磁盘格式带版本且以市场为键。
func TestFileStoreFormat(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rate-limit.json")
	if err := OpenFileStore(path).Save("spot", State{Used: 3}); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var file stateFile
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatal(err)
	}
	if file.Version != fileVersion {
		t.Fatalf("版本 = %d，期望 %d", file.Version, fileVersion)
	}
	if file.Markets["spot"].Used != 3 {
		t.Fatalf("spot 已用权重 = %d", file.Markets["spot"].Used)
	}
}

// TestFileStoreConcurrentSavesKeepBothMarkets 验证并发写不会丢掉另一个市场的最新状态。
func TestFileStoreConcurrentSavesKeepBothMarkets(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rate-limit.json")
	store := OpenFileStore(path)
	var wg sync.WaitGroup
	for _, market := range []string{"spot", "perp"} {
		wg.Add(1)
		go func(market string) {
			defer wg.Done()
			for index := 1; index <= 200; index++ {
				if err := store.Save(market, State{Used: index}); err != nil {
					t.Errorf("写入 %s 失败: %v", market, err)
					return
				}
			}
		}(market)
	}
	wg.Wait()

	reloaded := OpenFileStore(path)
	for _, market := range []string{"spot", "perp"} {
		state, ok := reloaded.Load(market)
		if !ok || state.Used != 200 {
			t.Fatalf("%s 未保留最新状态: %+v", market, state)
		}
	}
}

// TestFileStoreMissingFileIsEmpty 验证首次启动没有状态文件时从空状态开始。
func TestFileStoreMissingFileIsEmpty(t *testing.T) {
	store := OpenFileStore(filepath.Join(t.TempDir(), "rate-limit.json"))
	if _, ok := store.Load("spot"); ok {
		t.Fatal("文件不存在时不应带出状态")
	}
}

// TestFileStoreIgnoresCorruptFile 验证损坏文件按空状态启动，且新的写入可以覆盖它。
func TestFileStoreIgnoresCorruptFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rate-limit.json")
	if err := os.WriteFile(path, []byte("{ 不是 JSON"), 0o644); err != nil {
		t.Fatal(err)
	}

	store := OpenFileStore(path)
	if _, ok := store.Load("spot"); ok {
		t.Fatal("损坏文件不应带出状态")
	}
	if err := store.Save("spot", State{Used: 1}); err != nil {
		t.Fatal(err)
	}
	if state, ok := OpenFileStore(path).Load("spot"); !ok || state.Used != 1 {
		t.Fatalf("损坏文件应能被新状态覆盖: %+v", state)
	}
}

// TestFileStoreRejectsUnknownVersion 验证未知版本不会被误读。
func TestFileStoreRejectsUnknownVersion(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rate-limit.json")
	raw := []byte(`{"version":99,"markets":{"spot":{"used":9}}}`)
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}

	if _, ok := OpenFileStore(path).Load("spot"); ok {
		t.Fatal("未知版本应被忽略")
	}
}

// TestFileStoreSaveError 验证不可写路径返回错误而不是静默丢失。
func TestFileStoreSaveError(t *testing.T) {
	blocked := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(blocked, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	store := OpenFileStore(filepath.Join(blocked, "rate-limit.json"))
	if err := store.Save("spot", State{Used: 1}); err == nil {
		t.Fatal("不可写路径应返回错误")
	}
}

// TestFileStoreLeavesNoTempFiles 验证原子写不会残留临时文件。
func TestFileStoreLeavesNoTempFiles(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "rate-limit.json")
	if err := OpenFileStore(path).Save("spot", State{Used: 1}); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "rate-limit.json" {
		t.Fatalf("目录应只保留状态文件: %v", entries)
	}
}
