// Package protocol 是 Connector 对外契约的唯一来源：协议版本、错误码目录、
// 错误信封与响应信封都在这里定义；其他包只引用，不再各自维护码表或状态码。
package protocol

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"
)

// Version 是对外行情协议版本；URL 前缀、probe 声明与文档必须引用同一个值。
const Version = "2"

// Code 是稳定的错误码。新增错误必须先在这里登记状态码与可重试性，
// 不允许在 handler 或上游适配层临时拼字符串。
type Code string

const (
	InvalidRequest        Code = "INVALID_REQUEST"
	UnsupportedCapability Code = "UNSUPPORTED_CAPABILITY"
	RateLimited           Code = "RATE_LIMITED"
	AccessDenied          Code = "ACCESS_DENIED"
	ArchiveUnavailable    Code = "ARCHIVE_UNAVAILABLE"
	ReplayGap             Code = "REPLAY_GAP"
	TradeGap              Code = "TRADE_GAP"
	UpstreamUnavailable   Code = "UPSTREAM_UNAVAILABLE"
	Timeout               Code = "TIMEOUT"
	ResourceExhausted     Code = "RESOURCE_EXHAUSTED"
	NotFound              Code = "NOT_FOUND"
	StreamCapacity        Code = "STREAM_CAPACITY"
)

// Meta 是每个错误码的唯一元数据：HTTP 状态码与“调用方是否还能再试这一跳”。
// Retryable 描述的是调用方对 Connector 的重试，不是上游刚才抖了一下；
// 已经在 Connector 内部重试过的上游失败必须是 false，否则会重新长出乘数。
type Meta struct {
	Status    int
	Retryable bool
}

// catalog 是全部错误码的唯一登记处；按键稳定性由 Catalog 测试保证。
var catalog = map[Code]Meta{
	InvalidRequest:        {Status: http.StatusBadRequest, Retryable: false},
	UnsupportedCapability: {Status: http.StatusBadRequest, Retryable: false},
	RateLimited:           {Status: http.StatusTooManyRequests, Retryable: true},
	AccessDenied:          {Status: http.StatusForbidden, Retryable: false},
	ArchiveUnavailable:    {Status: http.StatusServiceUnavailable, Retryable: false},
	ReplayGap:             {Status: http.StatusConflict, Retryable: true},
	TradeGap:              {Status: http.StatusConflict, Retryable: true},
	UpstreamUnavailable:   {Status: http.StatusBadGateway, Retryable: false},
	Timeout:               {Status: http.StatusGatewayTimeout, Retryable: false},
	ResourceExhausted:     {Status: http.StatusUnprocessableEntity, Retryable: false},
	NotFound:              {Status: http.StatusNotFound, Retryable: false},
	StreamCapacity:        {Status: http.StatusServiceUnavailable, Retryable: true},
}

// Status 返回错误码对应的 HTTP 状态码；未登记的码视为内部错误。
func (c Code) Status() int {
	if meta, ok := catalog[c]; ok {
		return meta.Status
	}
	return http.StatusInternalServerError
}

// Retryable 返回调用方是否可能通过重试这一跳成功；未登记的码一律 false。
func (c Code) Retryable() bool { return catalog[c].Retryable }

// Known 判断错误码是否已登记。
func (c Code) Known() bool {
	_, ok := catalog[c]
	return ok
}

// Catalog 返回错误码目录的只读副本，供测试与文档同步校验。
func Catalog() map[Code]Meta {
	out := make(map[Code]Meta, len(catalog))
	for code, meta := range catalog {
		out[code] = meta
	}
	return out
}

// Error 是业务层唯一允许向上返回的错误类型。
type Error struct {
	Code       Code
	Message    string
	RetryAfter time.Duration
}

// New 构造一个没有等待时间的协议错误。
func New(code Code, message string) *Error { return &Error{Code: code, Message: message} }

// Newf 用格式化消息构造协议错误。
func Newf(code Code, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

// Error 实现 error；消息为空时只输出码。
func (e *Error) Error() string {
	if e.Message == "" {
		return string(e.Code)
	}
	return string(e.Code) + ": " + e.Message
}

// RetryAfterSeconds 把等待时间向上取整为 Retry-After 的秒数。
func (e *Error) RetryAfterSeconds() int64 {
	if e.RetryAfter <= 0 {
		return 0
	}
	return int64((e.RetryAfter + time.Second - 1) / time.Second)
}

// RequestID 为响应生成追踪 ID；不接受客户端传入值。
func RequestID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 10)
	}
	return hex.EncodeToString(b[:])
}

// envelope 是成功与失败共用的最外层结构。
type envelope struct {
	Data      any        `json:"data,omitempty"`
	Error     *errorBody `json:"error,omitempty"`
	RequestID string     `json:"requestId"`
}

// errorBody 是错误信封的唯一形状；retryable 与 retryAfterMs 是契约的一部分。
type errorBody struct {
	Code         Code   `json:"code"`
	Message      string `json:"message"`
	Retryable    bool   `json:"retryable"`
	RetryAfterMs int64  `json:"retryAfterMs,omitempty"`
}

// WriteSuccess 写出成功响应。
func WriteSuccess(w http.ResponseWriter, data any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_ = json.NewEncoder(w).Encode(envelope{Data: data, RequestID: RequestID()})
}

// WriteError 按错误码目录写出失败响应与可选的 Retry-After。
func WriteError(w http.ResponseWriter, err *Error) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if seconds := err.RetryAfterSeconds(); seconds > 0 {
		w.Header().Set("Retry-After", strconv.FormatInt(seconds, 10))
	}
	w.WriteHeader(err.Code.Status())
	body := errorBody{Code: err.Code, Message: err.Message, Retryable: err.Code.Retryable()}
	if err.RetryAfter > 0 {
		body.RetryAfterMs = err.RetryAfter.Milliseconds()
	}
	_ = json.NewEncoder(w).Encode(envelope{Error: &body, RequestID: RequestID()})
}
