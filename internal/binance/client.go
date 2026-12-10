// Package binance 封装 Binance REST 与 WebSocket 适配，现货与 USDT-M 永续共用一套协议实现。
// 权重预算与冷却由 internal/limit 负责；本包只把准入结果与上游状态映射成 protocol 错误码。
// 重试只在这里发生，并且必须从请求预算与进程级重试令牌桶里扣。
package binance

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"binanceconnector/internal/budget"
	"binanceconnector/internal/config"
	"binanceconnector/internal/limit"
	"binanceconnector/internal/model"
	"binanceconnector/internal/protocol"
)

// 重试只针对连接建立/复用失败：固定上限、全抖动，绝不重试超时或 4xx。
const retryBaseDelay = 150 * time.Millisecond

// Client 共用 HTTP Transport，按市场各自维护目录缓存；权重预算交给 limit.Limiter。
// 目录、历史文件与文档缓存都有独立生命周期，互不干扰。
type Client struct {
	Settings    config.Settings
	HTTP        *http.Client
	limits      *limit.Limiter
	retries     *budget.RetryBudget
	cacheMu     sync.Mutex
	cache       map[string]*directory
	archiveMu   sync.Mutex
	archiveJobs map[string]chan struct{}
}

// directory 是单个市场的品种目录缓存，永续与现货互不覆盖。
type directory struct {
	mu    sync.Mutex
	bytes []byte
	at    time.Time
}

// New 创建支持配置代理的客户端；store 为 nil 时不持久化限流状态。
// HTTP 客户端不再设置总超时：截止时间由请求预算提供，传输层只保留快速失败守卫。
func New(s config.Settings, store limit.Store) *Client {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.MaxIdleConnsPerHost = 16
	t.Proxy = ProxyFunc(s)
	t.DialContext = (&net.Dialer{Timeout: s.ConnectTimeout, KeepAlive: 30 * time.Second}).DialContext
	t.TLSHandshakeTimeout = s.ConnectTimeout
	t.ResponseHeaderTimeout = s.HeaderTimeout
	t.ExpectContinueTimeout = time.Second
	c := &Client{
		Settings:    s,
		HTTP:        &http.Client{Transport: t},
		limits:      limit.New(store),
		retries:     budget.NewRetryBudget(),
		cache:       make(map[string]*directory),
		archiveJobs: make(map[string]chan struct{}),
	}
	for _, market := range model.Markets() {
		c.cache[market] = &directory{}
	}
	return c
}

// ProxyFunc 返回 HTTP 与 WebSocket 共用的代理选择函数；ProxyOff 表示直连。
func ProxyFunc(s config.Settings) func(*http.Request) (*url.URL, error) {
	if s.Proxy == "" || s.Proxy == config.ProxyOff {
		return nil
	}
	u, err := url.Parse(s.Proxy)
	if err != nil {
		return nil
	}
	return http.ProxyURL(u)
}

// Close 冲刷限流状态并释放空闲连接。
func (c *Client) Close() {
	c.HTTP.CloseIdleConnections()
	if err := c.limits.Flush(); err != nil {
		slog.Warn("限流状态冲刷失败", "error", err)
	}
}

// market 返回市场的地址组；未知市场是调用方错误。
func (c *Client) market(market string) (config.MarketSettings, error) {
	settings, ok := c.Settings.Markets[market]
	if !ok || !model.ValidMarket(market) {
		return config.MarketSettings{}, protocol.Newf(protocol.InvalidRequest, "不支持的市场: %s", market)
	}
	return settings, nil
}

// marketDirectory 返回市场对应的目录缓存槽。
func (c *Client) marketDirectory(market string) (*directory, error) {
	if !model.ValidMarket(market) {
		return nil, protocol.Newf(protocol.InvalidRequest, "不支持的市场: %s", market)
	}
	slot, ok := c.cache[market]
	if !ok {
		return nil, protocol.Newf(protocol.InvalidRequest, "缺少市场目录缓存: %s", market)
	}
	return slot, nil
}

// Sleep 提供可取消等待，关闭服务不遗留重连 goroutine。
func Sleep(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// localLimitError 把本地准入结果映射成与上游一致的错误码，由 server 统一输出 429 + Retry-After。
func localLimitError(market string, err error) error {
	var limited *limit.ErrRateLimited
	if !errors.As(err, &limited) {
		return err
	}
	return &protocol.Error{
		Code:       protocol.RateLimited,
		Message:    market + " 市场本地限流，请按 Retry-After 等待后重试",
		RetryAfter: limited.RetryAfter(time.Now()),
	}
}

// request 获取一次上游响应；只在连接建立/复用失败时重试一次，
// 且重试必须同时通过请求预算与进程级重试令牌桶。
func (c *Client) request(ctx context.Context, market string, endpoint config.Endpoint, path string, query url.Values, weight int, key bool) (*http.Response, error) {
	settings, err := c.market(market)
	if err != nil {
		return nil, err
	}
	if err := c.limits.Acquire(market, weight, settings.WeightPerMinute); err != nil {
		return nil, localLimitError(market, err)
	}
	target := strings.TrimRight(settings.Base(endpoint), "/") + path
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, protocol.Newf(protocol.InvalidRequest, "构造上游请求失败: %v", err)
	}
	if key && c.Settings.APIKey != "" {
		req.Header.Set("X-MBX-APIKEY", c.Settings.APIKey)
	}
	c.retries.Deposit()
	resp, err := c.HTTP.Do(req)
	if err == nil {
		return c.finish(resp, market)
	}
	if !c.canRetry(ctx, err) {
		return nil, transportError(ctx, err)
	}
	// 全抖动等待；重试本身不改变上界，因为等待与后续尝试都受同一份预算约束。
	wait := time.Duration(rand.Int64N(int64(retryBaseDelay)))
	if err := Sleep(ctx, wait); err != nil {
		return nil, transportError(ctx, err)
	}
	resp, err = c.HTTP.Do(req.Clone(ctx))
	if err != nil {
		return nil, transportError(ctx, err)
	}
	return c.finish(resp, market)
}

// finish 校准时序权重并把非 2xx 上游状态翻译成协议错误。
func (c *Client) finish(resp *http.Response, market string) (*http.Response, error) {
	if n, err := strconv.Atoi(resp.Header.Get("X-MBX-USED-WEIGHT-1M")); err == nil {
		c.limits.Observe(market, n)
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return resp, nil
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	code := protocol.UpstreamUnavailable
	switch {
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == 418:
		code = protocol.RateLimited
	case resp.StatusCode == 451 || resp.StatusCode == http.StatusForbidden:
		code = protocol.AccessDenied
	case resp.StatusCode == http.StatusBadRequest:
		code = protocol.InvalidRequest
	case resp.StatusCode == http.StatusNotFound:
		code = protocol.NotFound
	}
	delay := retryAfter(resp)
	if code == protocol.RateLimited {
		if delay <= 0 {
			delay = time.Minute
		}
		c.limits.Block(market, time.Now().Add(delay))
	}
	return nil, &protocol.Error{Code: code, Message: strings.TrimSpace(string(body)), RetryAfter: delay}
}

// retryAfter 解析上游的 Retry-After（秒或 HTTP 日期）。
func retryAfter(resp *http.Response) time.Duration {
	raw := resp.Header.Get("Retry-After")
	if raw == "" {
		return 0
	}
	if sec, err := strconv.Atoi(raw); err == nil {
		return time.Duration(sec) * time.Second
	}
	if at, err := http.ParseTime(raw); err == nil {
		return time.Until(at)
	}
	return 0
}

// canRetry 只允许连接层瞬时失败；超时、取消与 TLS 错误一律交给调用方。
func (c *Client) canRetry(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return false
	}
	if !connectionFailure(err) {
		return false
	}
	scope := budget.FromContext(ctx)
	if scope == nil || !c.retries.Available() {
		return false
	}
	if !scope.TakeRetry(retryBaseDelay) {
		return false
	}
	return c.retries.Take()
}

// connectionFailure 判断错误是否来自连接建立/复用失败，而不是上游拒绝或超时。
func connectionFailure(err error) bool {
	if errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EPIPE) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	message := strings.ToLower(err.Error())
	for _, fragment := range []string{"connection reset", "connection refused", "broken pipe", "server closed idle connection"} {
		if strings.Contains(message, fragment) {
			return true
		}
	}
	return false
}

// transportError 把传输层失败收敛为协议错误；预算耗尽映射为 TIMEOUT。
func transportError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return protocol.New(protocol.Timeout, "上游响应超时")
	}
	return protocol.New(protocol.UpstreamUnavailable, err.Error())
}

// DepthFrame 返回带连续序号的盘口基线帧；盘口生命周期（快照 + 编号校验）只在适配层维护。
func (c *Client) DepthFrame(ctx context.Context, market, symbol string, limit, maxLevels int) (model.Frame, error) {
	snapshot, err := c.Depth(ctx, market, symbol, limit)
	if err != nil {
		return model.Frame{}, err
	}
	book, err := NewBook(market, symbol, snapshot, maxLevels)
	if err != nil {
		return model.Frame{}, protocol.New(protocol.UpstreamUnavailable, err.Error())
	}
	return book.Snapshot(), nil
}

// ReadArchiveTrades 读取已下载的归档并逐笔回调，保持 server 不接触归档格式细节。
func (c *Client) ReadArchiveTrades(ctx context.Context, filename, market, date string, emit func(model.Trade) error) error {
	return ReadArchive(ctx, filename, market, date, emit)
}

// get 解码有大小上限的 REST JSON，失败返回协议错误而非部分结果。
func (c *Client) get(ctx context.Context, market string, endpoint config.Endpoint, path string, query url.Values, weight int, key bool, out any) error {
	resp, err := c.request(ctx, market, endpoint, path, query, weight, key)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if err := json.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(out); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return protocol.Newf(protocol.UpstreamUnavailable, "解析 Binance JSON 失败: %v", err)
	}
	return nil
}
