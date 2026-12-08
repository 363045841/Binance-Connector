// 本文件验证浏览器来源白名单与限流账本路径的解析与校验。
package config

import (
	"os"
	"path/filepath"
	"testing"
)

// TestAllowedOrigins 验证逗号分隔解析、大小写归一与非法值拒绝。
func TestAllowedOrigins(t *testing.T) {
	t.Setenv("BINANCE_ALLOWED_ORIGINS", " https://Demo.Example:8443 ,, ")
	s, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(s.AllowedOrigins) != 1 || s.AllowedOrigins[0] != "https://demo.example:8443" {
		t.Fatalf("白名单解析结果: %v", s.AllowedOrigins)
	}

	t.Setenv("BINANCE_ALLOWED_ORIGINS", "https://demo.example/path")
	if _, err := Load(); err == nil {
		t.Fatal("带路径的来源应被拒绝")
	}
}

// TestLimitStatePath 验证限流账本默认落在归档缓存同级，且空串能真正关闭持久化。
func TestLimitStatePath(t *testing.T) {
	t.Setenv("BINANCE_CACHE_DIR", filepath.Join(t.TempDir(), "binance", "archives"))
	// 先注册再清空，让测试结束时恢复调用者原有的环境。
	t.Setenv("BINANCE_LIMIT_STATE", "sentinel")
	if err := os.Unsetenv("BINANCE_LIMIT_STATE"); err != nil {
		t.Fatal(err)
	}

	s, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(filepath.Dir(s.CacheDir), "rate-limit.json"); s.LimitState != want {
		t.Fatalf("默认路径 = %q，期望 %q", s.LimitState, want)
	}

	t.Setenv("BINANCE_LIMIT_STATE", "")
	if s, err := Load(); err != nil || s.LimitState != "" {
		t.Fatalf("空串应关闭持久化: %q %v", s.LimitState, err)
	}

	t.Setenv("BINANCE_LIMIT_STATE", filepath.Join(t.TempDir(), "custom.json"))
	if s, err := Load(); err != nil || s.LimitState == "" {
		t.Fatalf("显式路径应被采用: %q %v", s.LimitState, err)
	}
}
