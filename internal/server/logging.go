// 本文件实现失败请求日志中间件：把状态码 >= 400 的响应收敛成一条 WARN，
// 让桌面端只看到「行情失败」时，服务端仍能取出方法、路径、错误码、可重试性、
// 重试次数与耗时。成功响应不落日志。
package server

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"binanceconnector/internal/budget"
)

// failureLogBodyLimit 限制捕获的响应体长度；错误信封远小于该上限。
const failureLogBodyLimit = 1 << 10

// failureLogger 记录失败请求；必须挂在预算中间件内部，才能读到本次请求的重试次数。
// 包装保留 Flush 与 Unwrap，SSE 断言与写超时不受影响。
func failureLogger(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		recorder := &failureRecorder{ResponseWriter: w}
		started := time.Now()
		next.ServeHTTP(recorder, r)
		if !recorder.wrote || recorder.status < http.StatusBadRequest {
			return
		}
		// 错误信封形状由 protocol 唯一决定；这里只读取，不猜测其他结构。
		var envelope struct {
			Error *struct {
				Code      string `json:"code"`
				Message   string `json:"message"`
				Retryable bool   `json:"retryable"`
			} `json:"error"`
			RequestID string `json:"requestId"`
		}
		_ = json.Unmarshal(recorder.body.Bytes(), &envelope)
		code, message, retryable, requestID := "", "", false, envelope.RequestID
		if envelope.Error != nil {
			code, message, retryable = envelope.Error.Code, envelope.Error.Message, envelope.Error.Retryable
		}
		retries := 0
		if scope := budget.FromContext(r.Context()); scope != nil {
			retries = scope.Retries()
		}
		slog.Warn("请求失败",
			"method", r.Method,
			"path", r.URL.Path,
			"code", code,
			"status", recorder.status,
			"retryable", retryable,
			"retries", retries,
			"durationMs", time.Since(started).Milliseconds(),
			"requestId", requestID,
			"message", message,
		)
	})
}

// failureRecorder 记录首个状态码与响应体前 1KB，其余字节原样透传给下游。
type failureRecorder struct {
	http.ResponseWriter
	status int
	wrote  bool
	body   bytes.Buffer
}

// WriteHeader 记录首个状态码；重复调用仍转发给下层，由 net/http 自行处理。
func (r *failureRecorder) WriteHeader(status int) {
	if !r.wrote {
		r.wrote = true
		r.status = status
	}
	r.ResponseWriter.WriteHeader(status)
}

// Write 在未显式写状态码时按 200 记录，并只保留前 1KB 响应体用于解析错误信封。
func (r *failureRecorder) Write(p []byte) (int, error) {
	if !r.wrote {
		r.wrote = true
		r.status = http.StatusOK
	}
	if remain := failureLogBodyLimit - r.body.Len(); remain > 0 {
		r.body.Write(p[:min(len(p), remain)])
	}
	return r.ResponseWriter.Write(p)
}

// Flush 让 SSE handler 的 w.(http.Flusher) 断言继续成立。
func (r *failureRecorder) Flush() {
	if !r.wrote {
		r.wrote = true
		r.status = http.StatusOK
	}
	if flusher, ok := r.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

// Unwrap 暴露原始 ResponseWriter，使 http.ResponseController 的写超时能力不被包装挡住。
func (r *failureRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }
