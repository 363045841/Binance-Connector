// 本文件验证错误码目录与失败信封是对外契约的唯一来源。
package protocol

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// TestCatalogComplete 验证每个公开错误码都已登记，且状态码落在合法区间。
func TestCatalogComplete(t *testing.T) {
	codes := []Code{
		InvalidRequest, UnsupportedCapability, RateLimited, AccessDenied,
		ArchiveUnavailable, ReplayGap, TradeGap, UpstreamUnavailable,
		Timeout, ResourceExhausted, NotFound, StreamCapacity, Internal,
	}
	catalog := Catalog()
	if len(catalog) != len(codes) {
		t.Fatalf("目录有 %d 个码，公开列表有 %d 个", len(catalog), len(codes))
	}
	for _, code := range codes {
		meta, ok := catalog[code]
		if !ok {
			t.Fatalf("错误码未登记: %s", code)
		}
		if meta.Status < 400 || meta.Status > 599 {
			t.Fatalf("%s 的状态码非法: %d", code, meta.Status)
		}
		if !code.Known() {
			t.Fatalf("%s 的 Known() 应为 true", code)
		}
	}
}

// TestWriteErrorCarriesRetryContract 验证失败信封同时给出 retryable、retryAfterMs 与 Retry-After。
func TestWriteErrorCarriesRetryContract(t *testing.T) {
	w := httptest.NewRecorder()
	WriteError(w, &Error{Code: RateLimited, Message: "等待冷却", RetryAfter: 1500 * time.Millisecond})
	if w.Code != http.StatusTooManyRequests {
		t.Fatalf("状态 = %d", w.Code)
	}
	if got := w.Header().Get("Retry-After"); got != "2" {
		t.Fatalf("Retry-After = %q，期望向上取整为 2", got)
	}
	var body struct {
		Error struct {
			Code         string `json:"code"`
			Message      string `json:"message"`
			Retryable    bool   `json:"retryable"`
			RetryAfterMs int64  `json:"retryAfterMs"`
		} `json:"error"`
		RequestID string `json:"requestId"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Error.Code != "RATE_LIMITED" || !body.Error.Retryable || body.Error.RetryAfterMs != 1500 {
		t.Fatalf("错误信封不完整: %+v", body.Error)
	}
	if body.RequestID == "" {
		t.Fatal("失败响应必须带 requestId")
	}
}

// TestTimeoutIsNotCallerRetryable 验证连接器已经重试过的上游失败不会再诱导调用方重试。
func TestTimeoutIsNotCallerRetryable(t *testing.T) {
	w := httptest.NewRecorder()
	WriteError(w, New(Timeout, "请求超出预算"))
	if w.Code != http.StatusGatewayTimeout {
		t.Fatalf("状态 = %d", w.Code)
	}
	if w.Header().Get("Retry-After") != "" {
		t.Fatal("TIMEOUT 不应带 Retry-After")
	}
	var body struct {
		Error struct {
			Retryable bool `json:"retryable"`
		} `json:"error"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Error.Retryable {
		t.Fatal("TIMEOUT 必须标记为不可由调用方重试")
	}
}
