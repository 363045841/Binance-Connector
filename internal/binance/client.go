// Package binance 封装 Binance REST 与 WebSocket 适配，现货与 USDT-M 永续共用一套协议实现。
// 权重预算与冷却由 internal/limit 负责；本包只把准入结果映射成统一的错误码。
package binance

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"binanceconnector/internal/config"
	"binanceconnector/internal/limit"
	"binanceconnector/internal/model"
)

// Error 保留上游 HTTP 状态及重试时间，不把 429/451 隐藏成空行情。
type Error struct {
	Status        int
	Code, Message string
	RetryAfter    time.Duration
}

func (e *Error) Error() string { return fmt.Sprintf("%s: %s", e.Code, e.Message) }

// Client 共用 HTTP Transport，按市场各自维护目录缓存；权重预算交给 limit.Limiter。
// 目录、历史文件与文档缓存都有独立生命周期，互不干扰。
type Client struct {
	Settings    config.Settings
	HTTP        *http.Client
	limits      *limit.Limiter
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
func New(s config.Settings, store limit.Store) *Client {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.MaxIdleConnsPerHost = 16
	t.Proxy = ProxyFunc(s)
	c := &Client{Settings: s, HTTP: &http.Client{Transport: t, Timeout: s.HTTPTimeout}, limits: limit.New(store), cache: make(map[string]*directory), archiveJobs: make(map[string]chan struct{})}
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

// market 返回市场的地址组；未知市场返回错误。
func (c *Client) market(market string) (config.MarketSettings, error) {
	settings, ok := c.Settings.Markets[market]
	if !ok || !model.ValidMarket(market) {
		return config.MarketSettings{}, fmt.Errorf("不支持的市场: %s", market)
	}
	return settings, nil
}

// marketDirectory 返回市场对应的目录缓存槽。
func (c *Client) marketDirectory(market string) (*directory, error) {
	if !model.ValidMarket(market) {
		return nil, fmt.Errorf("不支持的市场: %s", market)
	}
	slot, ok := c.cache[market]
	if !ok {
		return nil, fmt.Errorf("缺少市场目录缓存: %s", market)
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

// localLimitError 把本地准入结果映射成与上游一致的错误码，
// 由 server.upstream 统一转成 429 + Retry-After。
func localLimitError(market string, err error) error {
	var limited *limit.ErrRateLimited
	if !errors.As(err, &limited) {
		return err
	}
	return &Error{
		Status:     http.StatusTooManyRequests,
		Code:       "RATE_LIMITED",
		Message:    fmt.Sprintf("%s 市场本地限流，请按 Retry-After 等待后重试", market),
		RetryAfter: limited.RetryAfter(time.Now()),
	}
}

// request 获取响应并校准上游出口权重；幂等 GET 在本地代理连接抖动时最多重试一次，
// 不做无限重试，也不掩盖 4xx/5xx 上游状态。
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
	var resp *http.Response
	for attempt := 0; ; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
		if err != nil {
			return nil, err
		}
		if key && c.Settings.APIKey != "" {
			req.Header.Set("X-MBX-APIKEY", c.Settings.APIKey)
		}
		resp, err = c.HTTP.Do(req)
		if err == nil {
			break
		}
		if attempt >= 1 || ctx.Err() != nil {
			return nil, err
		}
		if err := Sleep(ctx, 250*time.Millisecond); err != nil {
			return nil, err
		}
	}
	if n, err := strconv.Atoi(resp.Header.Get("X-MBX-USED-WEIGHT-1M")); err == nil {
		c.limits.Observe(market, n)
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return resp, nil
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	code := "UPSTREAM_UNAVAILABLE"
	if resp.StatusCode == 429 || resp.StatusCode == 418 {
		code = "RATE_LIMITED"
	}
	if resp.StatusCode == 451 || resp.StatusCode == 403 {
		code = "ACCESS_DENIED"
	}
	if resp.StatusCode == 400 {
		code = "INVALID_REQUEST"
	}
	delay := time.Duration(0)
	if raw := resp.Header.Get("Retry-After"); raw != "" {
		if sec, err := strconv.Atoi(raw); err == nil {
			delay = time.Duration(sec) * time.Second
		} else if at, err := http.ParseTime(raw); err == nil {
			delay = time.Until(at)
		}
	}
	if code == "RATE_LIMITED" {
		if delay <= 0 {
			delay = time.Minute
		}
		c.limits.Block(market, time.Now().Add(delay))
	}
	return nil, &Error{Status: resp.StatusCode, Code: code, Message: strings.TrimSpace(string(body)), RetryAfter: delay}
}

// get 解码有大小上限的 REST JSON，失败返回协议错误而非部分结果。
func (c *Client) get(ctx context.Context, market string, endpoint config.Endpoint, path string, query url.Values, weight int, key bool, out any) error {
	resp, err := c.request(ctx, market, endpoint, path, query, weight, key)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if err := json.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(out); err != nil {
		return fmt.Errorf("解析 Binance JSON: %w", err)
	}
	return nil
}
