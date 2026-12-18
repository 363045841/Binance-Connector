package network

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"binanceconnector/internal/protocol"
)

func TestParseConfig(t *testing.T) {
	valid := []struct {
		name string
		raw  string
		mode string
	}{
		{"direct", `{"mode":"direct"}`, modeDirect},
		{"environment", `{"mode":"environment"}`, modeEnvironment},
		{"manual", `{"mode":"manual","proxy":{"scheme":"socks5","host":"127.0.0.1","port":7890}}`, modeManual},
	}
	for _, tc := range valid {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := ParseConfig([]byte(tc.raw))
			if err != nil {
				t.Fatalf("ParseConfig() error = %v", err)
			}
			if cfg.Mode() != tc.mode {
				t.Fatalf("mode = %q, want %q", cfg.Mode(), tc.mode)
			}
		})
	}
	invalid := []struct {
		name string
		raw  string
	}{
		{"not object", `[]`},
		{"missing mode", `{}`},
		{"unknown mode", `{"mode":"system"}`},
		{"direct extra field", `{"mode":"direct","proxy":null}`},
		{"manual missing proxy", `{"mode":"manual"}`},
		{"manual extra field", `{"mode":"manual","proxy":{"scheme":"http","host":"h","port":1},"bypass":[]}`},
		{"proxy extra field", `{"mode":"manual","proxy":{"scheme":"http","host":"h","port":1,"user":"x"}}`},
		{"invalid scheme", `{"mode":"manual","proxy":{"scheme":"https","host":"h","port":1}}`},
		{"empty host", `{"mode":"manual","proxy":{"scheme":"http","host":"","port":1}}`},
		{"host with path", `{"mode":"manual","proxy":{"scheme":"http","host":"h/path","port":1}}`},
		{"host with spaces", `{"mode":"manual","proxy":{"scheme":"http","host":"h x","port":1}}`},
		{"port zero", `{"mode":"manual","proxy":{"scheme":"http","host":"h","port":0}}`},
		{"port too large", `{"mode":"manual","proxy":{"scheme":"http","host":"h","port":65536}}`},
		{"port fractional", `{"mode":"manual","proxy":{"scheme":"http","host":"h","port":1.5}}`},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ParseConfig([]byte(tc.raw)); err == nil {
				t.Fatalf("ParseConfig(%s) should fail", tc.raw)
			}
		})
	}
}

func TestConfigPersistence(t *testing.T) {
	root := t.TempDir()
	cfg, err := ReadConfig(root)
	if err != nil || cfg.Mode() != modeDirect {
		t.Fatalf("missing file should return direct default, got %v %q", err, cfg.Mode())
	}
	manual, err := ParseConfig([]byte(`{"mode":"manual","proxy":{"scheme":"http","host":"127.0.0.1","port":7890}}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := WriteConfig(root, manual); err != nil {
		t.Fatal(err)
	}
	loaded, err := ReadConfig(root)
	if err != nil || loaded.Mode() != modeManual {
		t.Fatalf("ReadConfig() = %q, %v", loaded.Mode(), err)
	}
	encoded, err := json.Marshal(loaded)
	if err != nil {
		t.Fatal(err)
	}
	var wire map[string]any
	if err := json.Unmarshal(encoded, &wire); err != nil {
		t.Fatal(err)
	}
	if wire["mode"] != "manual" {
		t.Fatalf("wire config = %s", encoded)
	}
	if err := os.WriteFile(filepath.Join(root, "network.json"), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadConfig(root); err == nil {
		t.Fatal("corrupt network.json should fail")
	}
}

func TestResolverProxyForURL(t *testing.T) {
	httpsTarget, _ := url.Parse("https://eapi.binance.com/eapi/v1/time")
	loopback, _ := url.Parse("http://127.0.0.1:8091/health")
	manual, _ := ParseConfig([]byte(`{"mode":"manual","proxy":{"scheme":"socks5","host":"127.0.0.1","port":7890}}`))
	cases := []struct {
		name   string
		config Config
		env    map[string]string
		target *url.URL
		want   string
		fail   bool
	}{
		{"direct ignores env", DirectConfig(), map[string]string{"HTTPS_PROXY": "http://127.0.0.1:9000"}, httpsTarget, "", false},
		{"manual ignores env", manual, map[string]string{"HTTPS_PROXY": "http://127.0.0.1:9000"}, httpsTarget, "socks5://127.0.0.1:7890", false},
		{"environment uses HTTPS_PROXY", Config{mode: modeEnvironment}, map[string]string{"HTTPS_PROXY": "socks5h://127.0.0.1:1080"}, httpsTarget, "socks5://127.0.0.1:1080", false},
		{"environment falls back to HTTP_PROXY", Config{mode: modeEnvironment}, map[string]string{"HTTP_PROXY": "http://127.0.0.1:7890"}, httpsTarget, "http://127.0.0.1:7890", false},
		{"environment respects NO_PROXY", Config{mode: modeEnvironment}, map[string]string{"HTTPS_PROXY": "http://127.0.0.1:7890", "NO_PROXY": ".binance.com"}, httpsTarget, "", false},
		{"environment skips loopback", Config{mode: modeEnvironment}, map[string]string{"HTTP_PROXY": "http://127.0.0.1:7890"}, loopback, "", false},
		{"environment rejects unsupported scheme", Config{mode: modeEnvironment}, map[string]string{"HTTPS_PROXY": "ftp://127.0.0.1:21"}, httpsTarget, "", true},
		{"environment rejects credentials", Config{mode: modeEnvironment}, map[string]string{"HTTPS_PROXY": "http://user:pass@127.0.0.1:7890"}, httpsTarget, "", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resolver := NewResolver(tc.config, func(key string) string { return tc.env[key] })
			got, err := resolver.ProxyForURL(tc.target)
			if tc.fail {
				if err == nil {
					t.Fatal("expected error")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if tc.want == "" {
				if got != nil {
					t.Fatalf("proxy = %s, want direct", got)
				}
				return
			}
			if got == nil || got.String() != tc.want {
				t.Fatalf("proxy = %v, want %s", got, tc.want)
			}
		})
	}
}

func TestHandlerLifecycle(t *testing.T) {
	root := t.TempDir()
	manager := newManager(root, DefaultConfig(), nil)
	handler := NewHandler(manager, func(_ context.Context, cfg Config) protocol.ConnectorNetworkTestResult {
		if cfg.Mode() == modeDirect {
			return protocol.ConnectorNetworkTestSuccess{
				Status:    protocol.ConnectorNetworkTestSuccessStatusOk,
				LatencyMs: 7,
			}
		}
		return protocol.ConnectorNetworkTestFailure{
			Status:  protocol.ConnectorNetworkTestFailureStatusFailed,
			Stage:   protocol.ConnectorNetworkTestStageProxyConnect,
			Message: "connection refused",
		}
	})
	request := func(method, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, bytes.NewBufferString(body))
		req.RemoteAddr = "127.0.0.1:12000"
		req.Host = "127.0.0.1:8091"
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}

	rec := request(http.MethodGet, apiPath, "")
	if rec.Code != http.StatusOK || !bytes.Contains(rec.Body.Bytes(), []byte(`"mode":"direct"`)) {
		t.Fatalf("GET = %d %s", rec.Code, rec.Body.String())
	}
	manual := `{"mode":"manual","proxy":{"scheme":"http","host":"127.0.0.1","port":7890}}`
	rec = request(http.MethodPut, apiPath, manual)
	if rec.Code != http.StatusNoContent || rec.Body.Len() != 0 {
		t.Fatalf("PUT = %d %q", rec.Code, rec.Body.String())
	}
	if got := manager.Config().Mode(); got != modeManual {
		t.Fatalf("manager mode = %q", got)
	}
	persisted, err := ReadConfig(root)
	if err != nil || persisted.Mode() != modeManual {
		t.Fatalf("persisted config = %q %v", persisted.Mode(), err)
	}
	rec = request(http.MethodPost, testAPIPath, manual)
	if rec.Code != http.StatusOK || !bytes.Contains(rec.Body.Bytes(), []byte(`"stage":"proxy-connect"`)) {
		t.Fatalf("test = %d %s", rec.Code, rec.Body.String())
	}
	direct := `{"mode":"direct"}`
	rec = request(http.MethodPut, apiPath, direct)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("PUT direct = %d %s", rec.Code, rec.Body.String())
	}
	rec = request(http.MethodPost, testAPIPath, direct)
	if rec.Code != http.StatusOK || !bytes.Contains(rec.Body.Bytes(), []byte(`"status":"ok"`)) {
		t.Fatalf("test direct = %d %s", rec.Code, rec.Body.String())
	}
	for _, tc := range []struct {
		name   string
		mutate func(*http.Request)
		body   string
		path   string
		method string
		status int
	}{
		{"extra field rejected", func(*http.Request) {}, `{"mode":"direct","proxy":{}}`, apiPath, http.MethodPut, http.StatusBadRequest},
		{"non-loopback remote rejected", func(r *http.Request) { r.RemoteAddr = "192.0.2.10:1234" }, "", apiPath, http.MethodGet, http.StatusForbidden},
		{"non-loopback host rejected", func(r *http.Request) { r.Host = "evil.test" }, "", apiPath, http.MethodGet, http.StatusForbidden},
		{"non-loopback origin rejected", func(r *http.Request) { r.Header.Set("Origin", "https://evil.test") }, "", apiPath, http.MethodGet, http.StatusForbidden},
		{"wrong method", func(*http.Request) {}, "", apiPath, http.MethodDelete, http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, bytes.NewBufferString(tc.body))
			req.RemoteAddr = "127.0.0.1:12000"
			req.Host = "127.0.0.1:8091"
			tc.mutate(req)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != tc.status {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tc.status, rec.Body.String())
			}
		})
	}
}
