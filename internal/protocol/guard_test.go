// 本文件是架构约束测试：用源码扫描把“唯一来源”变成 CI 失败，而不是靠记忆和 review。
// 规则只约束非测试代码，测试可以自由构造错误与场景。
package protocol

import (
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// repoRoot 从当前测试文件向上两级定位仓库根目录。
func repoRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("无法定位测试文件")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
}

// productionFile 判断是否为需要遵守架构约束的生产源文件。
func productionFile(path string) bool {
	return strings.HasSuffix(path, ".go") && !strings.HasSuffix(path, "_test.go")
}

// TestErrorCodesOnlyInProtocol 验证错误码字面量只出现在 protocol 包。
func TestErrorCodesOnlyInProtocol(t *testing.T) {
	root := repoRoot(t)
	codes := Catalog()
	_ = filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if entry.IsDir() {
			// 跳过 .git 与 CI 注入的协议仓 checkout，只约束本仓库自身的源码。
			if entry.Name() == ".git" || path == filepath.Join(root, "kmap-protocol") {
				return fs.SkipDir
			}
			return nil
		}
		if !productionFile(path) {
			return nil
		}
		rel, _ := filepath.Rel(root, path)
		if strings.HasPrefix(filepath.ToSlash(rel), "internal/protocol/") {
			return nil
		}
		raw, readErr := os.ReadFile(path)
		if readErr != nil {
			return nil
		}
		text := string(raw)
		for code := range codes {
			if strings.Contains(text, `"`+string(code)+`"`) {
				t.Errorf("%s 直接写了错误码 %q；必须引用 protocol 常量", rel, code)
			}
		}
		return nil
	})
}

// TestHTTPClientOnlyInTransport 验证只有上游适配层可以创建 HTTP 客户端。
func TestHTTPClientOnlyInTransport(t *testing.T) {
	assertOnlyIn(t, "http.Client{", "internal/binance/")
}

// TestServerDoesNotImportTransport 验证 server 只依赖 MarketData 接口，不直接引用上游适配层。
func TestServerDoesNotImportTransport(t *testing.T) {
	assertOnlyIn(t, `"binanceconnector/internal/binance"`, "cmd/")
}

// TestTimeoutsOnlyInBudget 验证请求截止时间只能由 budget 包创建；cmd 的进程关闭除外。
func TestTimeoutsOnlyInBudget(t *testing.T) {
	assertOnlyIn(t, "context.WithTimeout(", "internal/budget/", "cmd/")
}

// TestEnvironmentOnlyInConfig 验证环境变量只在配置包读取。
func TestEnvironmentOnlyInConfig(t *testing.T) {
	assertOnlyIn(t, "os.Getenv(", "internal/config/")
	assertOnlyIn(t, "os.LookupEnv(", "internal/config/")
}

// assertOnlyIn 扫描生产代码，断言指定片段只出现在允许的目录前缀中。
func assertOnlyIn(t *testing.T, fragment string, prefixes ...string) {
	t.Helper()
	root := repoRoot(t)
	_ = filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if entry.IsDir() {
			// 跳过 .git 与 CI 注入的协议仓 checkout，只约束本仓库自身的源码。
			if entry.Name() == ".git" || path == filepath.Join(root, "kmap-protocol") {
				return fs.SkipDir
			}
			return nil
		}
		if !productionFile(path) {
			return nil
		}
		raw, readErr := os.ReadFile(path)
		if readErr != nil || !strings.Contains(string(raw), fragment) {
			return nil
		}
		rel, _ := filepath.Rel(root, path)
		rel = filepath.ToSlash(rel)
		for _, prefix := range prefixes {
			if strings.HasPrefix(rel, prefix) {
				return nil
			}
		}
		t.Errorf("%s 出现 %q；该职责只允许在 %s", rel, fragment, strings.Join(prefixes, "、"))
		return nil
	})
}
