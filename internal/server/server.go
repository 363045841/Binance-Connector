// Package server 提供 V1 行情 REST、SSE 与历史成交 NDJSON，所有流共用 Hub。
// 同一 Binance 源下的现货（spot）与 USDT-M 永续（perp）是两个市场：
// 品种 ID 前缀（binance:spot: / binance:perp:）是唯一身份来源，
// 查询参数 market 只在没有品种 ID 可用的端点（如单 symbol 流）上使用。
package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"binanceconnector/internal/binance"
	"binanceconnector/internal/config"
	"binanceconnector/internal/model"
	"binanceconnector/internal/stream"
)

const prefix = "/api/v2/market-data"

// Server 持有依赖与路由；关闭流资源与 HTTP 监听分别由 main 编排。
type Server struct {
	Client   *binance.Client
	Hub      *stream.Hub
	Settings config.Settings
	handler  http.Handler
}

// New 装配标准库路由；成交与深度扩展不复用旧版 /api/binance 路径。
func New(c *binance.Client, s config.Settings) *Server {
	server := &Server{Client: c, Hub: stream.NewHub(s, c.Run), Settings: s}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		success(w, map[string]any{"status": "ok", "sourceId": model.SourceID, "markets": model.Markets()})
	})
	mux.HandleFunc("GET "+prefix+"/sources/binance/probe", server.probe)
	mux.HandleFunc("POST "+prefix+"/instruments/search", server.search)
	mux.HandleFunc("POST "+prefix+"/bars", server.bars)
	mux.HandleFunc("POST "+prefix+"/trades", server.trades)
	mux.HandleFunc("POST "+prefix+"/trades/range", server.tradeRange)
	mux.HandleFunc("POST "+prefix+"/footprint/range", server.footprintRange)
	mux.HandleFunc("GET "+prefix+"/sources/binance/depth", server.depth)
	mux.HandleFunc("GET "+prefix+"/sources/binance/stream", server.liveBars)
	mux.HandleFunc("GET "+prefix+"/sources/binance/quotes", server.liveQuotes)
	mux.HandleFunc("GET "+prefix+"/sources/binance/trades/stream", server.liveTrades)
	mux.HandleFunc("GET "+prefix+"/sources/binance/depth/stream", server.liveDepth)
	mux.HandleFunc("GET "+prefix+"/sources/binance/trades/archive", server.archive)
	mux.HandleFunc("GET "+prefix+"/sources/binance/funding", server.funding)
	mux.HandleFunc("GET "+prefix+"/sources/binance/open-interest", server.openInterest)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		failure(w, "NOT_FOUND", "接口不存在或请求方法不匹配", 404, 0)
	})
	server.handler = server.cors(mux)
	return server
}

// ServeHTTP 实现可供 httptest 和生产共享的 Handler。
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.handler.ServeHTTP(w, r) }

// Close 释放共享订阅及上游连接。
func (s *Server) Close() { s.Hub.Close(); s.Client.Close() }

// cors 放行本机页面与显式配置的外部来源，并在 PNA 预检上补充允许头。
func (s *Server) cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		if origin != "" {
			if !s.allowedOrigin(origin) {
				failure(w, "ACCESS_DENIED", "来源未放行，请通过 BINANCE_ALLOWED_ORIGINS 配置", 403, 0)
				return
			}
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Add("Vary", "Origin")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Last-Event-ID")
			w.Header().Set("Access-Control-Expose-Headers", "Retry-After")
			// Chrome 对公开页面访问本机的请求会先发 PNA 预检，缺少该头会被拦截。
			if r.Header.Get("Access-Control-Request-Private-Network") == "true" {
				w.Header().Set("Access-Control-Allow-Private-Network", "true")
				w.Header().Add("Vary", "Access-Control-Request-Private-Network")
			}
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// allowedOrigin 判断浏览器来源：loopback 始终允许，其余按配置精确匹配。
func (s *Server) allowedOrigin(origin string) bool {
	u, err := url.Parse(origin)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" ||
		u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return false
	}
	if u.Hostname() == "localhost" || u.Hostname() == "127.0.0.1" || u.Hostname() == "::1" {
		return true
	}
	normalized := strings.ToLower(u.Scheme + "://" + u.Host)
	for _, allowed := range s.Settings.AllowedOrigins {
		if normalized == allowed {
			return true
		}
	}
	return false
}

// requestID 为 envelope 生成追踪 ID，不接受客户端任意反射值。
func requestID() string {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 10)
	}
	return hex.EncodeToString(b)
}

// success 发送 V1 成功 envelope。
func success(w http.ResponseWriter, data any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_ = json.NewEncoder(w).Encode(map[string]any{"data": data, "requestId": requestID()})
}

// failure 发送确定的错误码与可选 Retry-After。
func failure(w http.ResponseWriter, code, message string, status int, delay time.Duration) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if delay > 0 {
		w.Header().Set("Retry-After", strconv.FormatInt(int64(delay.Seconds()+0.999), 10))
	}
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"code": code, "message": message}, "requestId": requestID()})
}

// upstream 保留限频及地区错误语义；不自动把认证错误改成行情为空。
func upstream(w http.ResponseWriter, err error) {
	var remote *binance.Error
	if errors.As(err, &remote) {
		status := 502
		if remote.Code == "RATE_LIMITED" {
			status = 429
		}
		if remote.Code == "ACCESS_DENIED" {
			status = 403
		}
		if remote.Code == "INVALID_REQUEST" {
			status = 400
		}
		if remote.Code == "RESOURCE_EXHAUSTED" {
			status = 422
		}
		if remote.Status == 404 {
			status = 404
		}
		failure(w, remote.Code, remote.Message, status, remote.RetryAfter)
		return
	}
	if errors.Is(err, context.DeadlineExceeded) {
		failure(w, "TIMEOUT", err.Error(), 504, 0)
		return
	}
	failure(w, "UPSTREAM_UNAVAILABLE", err.Error(), 502, 0)
}

// decode 拒绝超大、未知字段或拼接多个 JSON 的请求。
func decode(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		failure(w, "INVALID_REQUEST", err.Error(), 400, 0)
		return false
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		failure(w, "INVALID_REQUEST", "请求只能包含一个 JSON", 400, 0)
		return false
	}
	return true
}

// instrumentInput 只接受 V1 的路由引用，不在 API 中保存用户图表状态。
type instrumentInput struct {
	ID          string         `json:"id"`
	Symbol      string         `json:"symbol"`
	Exchange    string         `json:"exchange,omitempty"`
	ProviderRef map[string]any `json:"providerRef,omitempty"`
}

// resolveInstrument 校验来源、市场与稳定 ID，防止跨市场混用成交与背景 K 线。
// 市场只由 ID 前缀决定；providerRef 若出现必须与 ID 一致，而不是另立一套真相。
func resolveInstrument(source string, instrument instrumentInput) (market, symbol string, err error) {
	if source != model.SourceID {
		return "", "", fmt.Errorf("sourceId 必须为 binance")
	}
	market, symbol, ok := model.SymbolFromInstrumentID(instrument.ID)
	if !ok {
		return "", "", fmt.Errorf("instrument.id 必须为 binance:spot:<symbol> 或 binance:perp:<symbol>")
	}
	if instrument.Symbol != "" {
		normalized, err := model.Symbol(instrument.Symbol)
		if err != nil {
			return "", "", err
		}
		if normalized != symbol {
			return "", "", fmt.Errorf("instrument.symbol 与 instrument.id 不一致")
		}
	}
	if raw, ok := instrument.ProviderRef["market"]; ok && raw != market {
		return "", "", fmt.Errorf("providerRef.market 与 instrument.id 的市场不一致")
	}
	if value, ok := instrument.ProviderRef["symbol"]; ok && value != symbol {
		return "", "", fmt.Errorf("providerRef.symbol 与 symbol 不一致")
	}
	return market, symbol, nil
}

// probe 报告真实 REST 探测结果，不把本机启动等同于上游可用。
func (s *Server) probe(w http.ResponseWriter, r *http.Request) {
	market, ok := queryMarket(w, r)
	if !ok {
		return
	}
	started := time.Now()
	status, message := "online", fmt.Sprintf("Binance %s REST 可达；流连接状态由 SSE status 报告", market)
	if err := s.Client.Ping(r.Context(), market); err != nil {
		status = "offline"
		message = err.Error()
	}
	capabilities := model.Capabilities()
	if market == model.MarketPerp {
		capabilities = model.PerpCapabilities()
	}
	success(w, map[string]any{"protocolVersion": "2", "status": status, "checkedAt": time.Now().UnixMilli(), "latencyMs": time.Since(started).Milliseconds(), "message": message, "market": market, "marketModels": []any{model.MarketModel(market)}, "capabilities": capabilities})
}

// search 搜索品种目录；market 为空时合并全部市场，显式声明时只搜该市场。
// 目录本身是跨市场的：同一代码在现货与永续各有一条独立身份，搜索必须能同时看到两者，
// 否则用户不加后缀就永远搜不到永续。任一市场查询失败即整体失败，
// 不返回半个市场的结果——那会被误读成「该品种不存在」。
func (s *Server) search(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SourceID        string   `json:"sourceId"`
		Market          string   `json:"market,omitempty"`
		Keyword         string   `json:"keyword"`
		Limit           int      `json:"limit"`
		InstrumentTypes []string `json:"instrumentTypes,omitempty"`
	}
	if !decode(w, r, &body) {
		return
	}
	if body.SourceID != model.SourceID || body.Limit < 1 || body.Limit > 100 || len(body.Keyword) > 128 {
		failure(w, "INVALID_REQUEST", "sourceId/market/limit/keyword 无效", 400, 0)
		return
	}
	// 空 market 表示不限市场，按声明顺序逐个查询后合并。
	markets := model.Markets()
	if body.Market != "" {
		if !model.ValidMarket(body.Market) {
			failure(w, "INVALID_REQUEST", "sourceId/market/limit/keyword 无效", 400, 0)
			return
		}
		markets = []string{body.Market}
	}
	// 类别过滤按源真正提供的类别求交集：本源没有请求的类别时返回空列表，
	// 既不把「本源没有该类别」当成错误，也不跳过过滤把其他类别塞回结果。
	allowed := make(map[string]struct{}, len(body.InstrumentTypes))
	for _, instrumentType := range body.InstrumentTypes {
		allowed[instrumentType] = struct{}{}
	}
	keyword := strings.ToUpper(strings.TrimSpace(body.Keyword))
	matches := make([]model.Instrument, 0, body.Limit*len(markets))
	for _, market := range markets {
		items, err := s.Client.Instruments(r.Context(), market)
		if err != nil {
			upstream(w, err)
			return
		}
		for _, item := range items {
			_, allowedType := allowed[item.InstrumentType]
			if len(allowed) > 0 && !allowedType {
				continue
			}
			if strings.Contains(item.Symbol, keyword) || strings.Contains(strings.ToUpper(item.Name), keyword) {
				matches = append(matches, item)
			}
		}
	}
	// 合并后按代码排序再截断，而不是「先拼现货再截断」：同一代码在两个市场各有一条
	// 独立身份，排序让它们相邻，截断就不会只留下其中一个。稳定排序保留市场声明顺序
	//（现货在前），与「不带后缀即现货」的输入约定一致。
	sort.SliceStable(matches, func(i, j int) bool { return matches[i].Symbol < matches[j].Symbol })
	if len(matches) > body.Limit {
		matches = matches[:body.Limit]
	}
	success(w, map[string]any{"items": matches})
}

// bars 获取 exclusive 游标之前的 UTC 原生历史 K 线。
func (s *Server) bars(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SourceID    string          `json:"sourceId"`
		Instrument  instrumentInput `json:"instrument"`
		Period      string          `json:"period"`
		Adjustment  string          `json:"adjustment"`
		Aggregation string          `json:"aggregation"`
		Limit       int             `json:"limit"`
		Before      *int64          `json:"beforeTimestamp,omitempty"`
	}
	if !decode(w, r, &body) {
		return
	}
	market, symbol, err := resolveInstrument(body.SourceID, body.Instrument)
	if err != nil {
		failure(w, "INVALID_REQUEST", err.Error(), 400, 0)
		return
	}
	if _, ok := model.Periods[body.Period]; !ok {
		failure(w, "UNSUPPORTED_CAPABILITY", "不支持该周期", 400, 0)
		return
	}
	if body.Limit < 1 || body.Limit > 1000 || (body.Before != nil && *body.Before <= 0) {
		failure(w, "INVALID_REQUEST", "limit 必须为 1–1000，beforeTimestamp 必须为正毫秒", 400, 0)
		return
	}
	if (body.Adjustment != "" && body.Adjustment != "none") || (body.Aggregation != "" && body.Aggregation != "original") {
		failure(w, "UNSUPPORTED_CAPABILITY", "仅支持 none / original", 400, 0)
		return
	}
	items, err := s.Client.Bars(r.Context(), market, symbol, body.Period, body.Limit, body.Before)
	if err != nil {
		upstream(w, err)
		return
	}
	older := "unknown"
	if len(items) == 0 {
		older = "exhausted"
	}
	success(w, map[string]any{"instrumentId": body.Instrument.ID, "market": market, "period": body.Period, "adjustment": "none", "aggregation": "original", "timezone": "UTC", "volumeUnit": "baseAsset", "items": items, "olderData": older})
}

// trades 获取有界成交批次，raw 的游标是 tradeId，aggregated 的游标是 aggTradeId。
func (s *Server) trades(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SourceID   string          `json:"sourceId"`
		Instrument instrumentInput `json:"instrument"`
		Kind       string          `json:"kind"`
		Limit      int             `json:"limit"`
		FromID     *string         `json:"fromId,omitempty"`
		Start      *int64          `json:"startTime,omitempty"`
		End        *int64          `json:"endTime,omitempty"`
	}
	if !decode(w, r, &body) {
		return
	}
	market, symbol, err := resolveInstrument(body.SourceID, body.Instrument)
	if err != nil {
		failure(w, "INVALID_REQUEST", err.Error(), 400, 0)
		return
	}
	if body.Kind == "" {
		body.Kind = "raw"
	}
	if (body.Kind != "raw" && body.Kind != "aggregated") || body.Limit < 1 || body.Limit > 1000 {
		failure(w, "INVALID_REQUEST", "kind 为 raw/aggregated，limit 为 1–1000", 400, 0)
		return
	}
	var from *int64
	if body.FromID != nil {
		value, err := strconv.ParseInt(*body.FromID, 10, 64)
		if err != nil || value < 0 {
			failure(w, "INVALID_REQUEST", "fromId 必须为非负整数字符串", 400, 0)
			return
		}
		from = &value
	}
	if (body.Start != nil && *body.Start <= 0) || (body.End != nil && *body.End <= 0) || (body.Start != nil && body.End != nil && *body.End < *body.Start) {
		failure(w, "INVALID_REQUEST", "时间范围无效", 400, 0)
		return
	}
	if body.Kind == "raw" && (body.Start != nil || body.End != nil) {
		failure(w, "UNSUPPORTED_CAPABILITY", "raw 使用 fromId 分页；按日期读取请使用 archive", 400, 0)
		return
	}
	if from != nil && (body.Start != nil || body.End != nil) {
		failure(w, "INVALID_REQUEST", "fromId 与时间范围不能混用", 400, 0)
		return
	}
	var items []model.Trade
	if body.Kind == "raw" {
		items, err = s.Client.Trades(r.Context(), market, symbol, from, body.Limit)
	} else {
		q := url.Values{"limit": {strconv.Itoa(body.Limit)}}
		if from != nil {
			q.Set("fromId", strconv.FormatInt(*from, 10))
		}
		if body.Start != nil {
			q.Set("startTime", strconv.FormatInt(*body.Start, 10))
		}
		if body.End != nil {
			q.Set("endTime", strconv.FormatInt(*body.End, 10))
		}
		items, err = s.Client.AggTrades(r.Context(), market, symbol, q)
	}
	if err != nil {
		upstream(w, err)
		return
	}
	next := ""
	if len(items) > 0 {
		id, _ := strconv.ParseInt(items[len(items)-1].TradeID, 10, 64)
		next = strconv.FormatInt(id+1, 10)
	}
	success(w, map[string]any{"sourceId": model.SourceID, "instrumentId": body.Instrument.ID, "market": market, "kind": body.Kind, "volumeUnit": "baseAsset", "items": items, "nextFromId": next, "coverage": map[string]any{"status": "page", "completeRange": false}})
}

// queryMarket 解析单品种端点上的市场参数；缺省为现货，未知市场直接拒绝。
func queryMarket(w http.ResponseWriter, r *http.Request) (string, bool) {
	market := r.URL.Query().Get("market")
	if market == "" {
		return model.MarketSpot, true
	}
	if !model.ValidMarket(market) {
		failure(w, "INVALID_REQUEST", "未知市场: "+market, 400, 0)
		return "", false
	}
	return market, true
}

// tradeRange 返回具有确定覆盖边界的原始成交，失败时不发布半份统计数据。
func (s *Server) tradeRange(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SourceID   string          `json:"sourceId"`
		Instrument instrumentInput `json:"instrument"`
		From       int64           `json:"from"`
		To         int64           `json:"to"`
	}
	if !decode(w, r, &body) {
		return
	}
	market, symbol, err := resolveInstrument(body.SourceID, body.Instrument)
	if err != nil {
		failure(w, "INVALID_REQUEST", err.Error(), 400, 0)
		return
	}
	if body.From <= 0 || body.To <= body.From || body.To > time.Now().UnixMilli() || body.To-body.From > 7*24*time.Hour.Milliseconds() {
		failure(w, "INVALID_REQUEST", "成交时间范围必须为已发生的左闭右开区间，最多七天", 400, 0)
		return
	}
	items, err := s.Client.TradeRange(r.Context(), market, symbol, body.From, body.To)
	if err != nil {
		upstream(w, err)
		return
	}
	success(w, map[string]any{"items": items, "market": market, "range": map[string]int64{"from": body.From, "to": body.To}, "complete": true})
}

// footprintRange 返回按 bar 区间聚合的足迹数据；区间由图表按自己的 bar 边界给出，
// Connector 只负责把成交按价格档位累计，前端不再接收逐笔成交。
func (s *Server) footprintRange(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SourceID   string                 `json:"sourceId"`
		Instrument instrumentInput        `json:"instrument"`
		RowSize    string                 `json:"rowSize"`
		Ranges     []model.FootprintRange `json:"ranges"`
	}
	if !decode(w, r, &body) {
		return
	}
	market, symbol, err := resolveInstrument(body.SourceID, body.Instrument)
	if err != nil {
		failure(w, "INVALID_REQUEST", err.Error(), 400, 0)
		return
	}
	series, err := s.Client.Footprint(r.Context(), market, symbol, body.Ranges, body.RowSize)
	if err != nil {
		upstream(w, err)
		return
	}
	success(w, series)
}

// querySymbol 校验单品种端点的 symbol 参数，市场由调用方用 queryMarket 取得。
func querySymbol(w http.ResponseWriter, r *http.Request) (string, bool) {
	symbol, err := model.Symbol(r.URL.Query().Get("symbol"))
	if err != nil {
		failure(w, "INVALID_REQUEST", err.Error(), 400, 0)
		return "", false
	}
	return symbol, true
}

// marketSymbol 是批量流订阅解析出的市场与交易对，二者一起才构成订阅身份。
type marketSymbol struct {
	Market string
	Symbol string
}

// queryInstruments 解析批量品种参数，保持请求顺序并去掉重复 ID。
func queryInstruments(w http.ResponseWriter, r *http.Request) ([]marketSymbol, bool) {
	out := make([]marketSymbol, 0, 4)
	seen := make(map[string]struct{})
	for _, part := range strings.Split(r.URL.Query().Get("instruments"), ",") {
		id := strings.TrimSpace(part)
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		market, symbol, ok := model.SymbolFromInstrumentID(id)
		if !ok {
			failure(w, "INVALID_REQUEST", "无效的 instrumentId: "+id, 400, 0)
			return nil, false
		}
		seen[id] = struct{}{}
		out = append(out, marketSymbol{Market: market, Symbol: symbol})
	}
	if len(out) == 0 {
		failure(w, "INVALID_REQUEST", "instruments 不能为空", 400, 0)
		return nil, false
	}
	return out, true
}

// depth 返回已知档位的直接 REST 基线，而不是常驻缓存的旧快照。
func (s *Server) depth(w http.ResponseWriter, r *http.Request) {
	market, ok := queryMarket(w, r)
	if !ok {
		return
	}
	symbol, ok := querySymbol(w, r)
	if !ok {
		return
	}
	limit := s.Settings.SnapshotLimit
	if raw := r.URL.Query().Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 5000 {
			failure(w, "INVALID_REQUEST", "limit 为 1–5000", 400, 0)
			return
		}
		limit = n
	}
	snap, err := s.Client.Depth(r.Context(), market, symbol, limit)
	if err != nil {
		upstream(w, err)
		return
	}
	book, err := binance.NewBook(market, symbol, snap, s.Settings.MaxBookLevels)
	if err != nil {
		upstream(w, err)
		return
	}
	success(w, book.Snapshot())
}

// liveBars 复用当前图表 V1 实时 K 线 URL 与帧类型。
func (s *Server) liveBars(w http.ResponseWriter, r *http.Request) {
	instruments, ok := queryInstruments(w, r)
	if !ok {
		return
	}
	period := r.URL.Query().Get("period")
	if _, ok := model.Periods[period]; !ok {
		failure(w, "UNSUPPORTED_CAPABILITY", "不支持该周期", 400, 0)
		return
	}
	if a := r.URL.Query().Get("aggregation"); a != "" && a != "original" {
		failure(w, "UNSUPPORTED_CAPABILITY", "仅支持 original", 400, 0)
		return
	}
	keys := make([]stream.Key, len(instruments))
	for i, instrument := range instruments {
		keys[i] = stream.Key{Market: instrument.Market, Kind: "bars", Symbol: instrument.Symbol, Period: period}
	}
	s.sse(w, r, keys, mapLiveBarEntry, true, 1)
}

// mapLiveBarEntry 把内部共享 Topic 的连接状态帧转换为 V1.1 流协议 status 帧，
// 过滤成交流专用的 CONNECTING 占位，避免客户端按 V1.1 校验时将 code 字段判为协议错误。
func mapLiveBarEntry(entry stream.Entry) (stream.Entry, bool) {
	var frame struct {
		Type         string `json:"type"`
		Code         string `json:"code"`
		Message      string `json:"message"`
		InstrumentID string `json:"instrumentId"`
	}
	if err := json.Unmarshal(entry.Data, &frame); err != nil || frame.Type != "status" {
		return entry, true
	}
	var status, detail string
	switch frame.Code {
	case "CONNECTING":
		return entry, false
	case "CONNECTED":
		status = "live"
	case "DISCONNECTED":
		status = "upstream-error"
		detail = frame.Message
	default:
		return entry, false
	}
	payload := map[string]any{
		"type":         "status",
		"instrumentId": frame.InstrumentID,
		"status":       status,
	}
	if detail != "" {
		payload["detail"] = detail
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return entry, false
	}
	return stream.Entry{ID: entry.ID, Seq: entry.Seq, Data: data}, true
}

// liveTrades 为 raw 和 aggregated 创建隔离的订阅及回放空间。
func (s *Server) liveTrades(w http.ResponseWriter, r *http.Request) {
	market, ok := queryMarket(w, r)
	if !ok {
		return
	}
	symbol, ok := querySymbol(w, r)
	if !ok {
		return
	}
	kind := r.URL.Query().Get("kind")
	keyKind := "trades"
	if kind == "aggregated" {
		keyKind = "aggTrades"
	} else if kind != "" && kind != "raw" {
		failure(w, "INVALID_REQUEST", "kind 为 raw/aggregated", 400, 0)
		return
	}
	s.sse(w, r, []stream.Key{{Market: market, Kind: keyKind, Symbol: symbol}}, nil, false, 0)
}

// liveDepth 订阅经过本地连续性校验的盘口快照与绝对量增量。
func (s *Server) liveDepth(w http.ResponseWriter, r *http.Request) {
	market, ok := queryMarket(w, r)
	if !ok {
		return
	}
	symbol, ok := querySymbol(w, r)
	if !ok {
		return
	}
	s.sse(w, r, []stream.Key{{Market: market, Kind: "depth", Symbol: symbol}}, nil, false, 0)
}

// entryMapper 把上游帧改写成下游协议帧；nil 表示原样透传。
type entryMapper func(stream.Entry) (stream.Entry, bool)

// sse 把一个或多个 topic 合并到一条 SSE 连接。
// 单流连接沿用 Last-Event-ID 续传；多流连接的游标无法用单个 ID 表达，改为重新快照。
func (s *Server) sse(w http.ResponseWriter, r *http.Request, keys []stream.Key, mapper entryMapper, live bool, snapshotSize int) {
	if _, ok := w.(http.Flusher); !ok {
		failure(w, "UNSUPPORTED_CAPABILITY", "HTTP Transport 不支持流式响应", 500, 0)
		return
	}
	subs := make([]*stream.Subscription, 0, len(keys))
	defer func() {
		for _, sub := range subs {
			sub.Close()
		}
	}()
	lastID := ""
	if !live && len(keys) == 1 {
		lastID = r.Header.Get("Last-Event-ID")
	}
	for _, key := range keys {
		sub, err := s.Hub.Subscribe(key, lastID)
		if err != nil {
			failure(w, "RESOURCE_EXHAUSTED", err.Error(), 503, 0)
			return
		}
		subs = append(subs, sub)
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	control := http.NewResponseController(w)
	var seq int64
	write := func(entry stream.Entry) error {
		if mapper != nil {
			mapped, ok := mapper(entry)
			if !ok {
				return nil
			}
			entry = mapped
		}
		_ = control.SetWriteDeadline(time.Now().Add(s.Settings.WriteTimeout))
		data := entry.Data
		if live {
			data = stampFrame(data, seq)
			seq++
		} else if entry.ID != "" {
			if _, err := fmt.Fprintf(w, "id: %s\n", entry.ID); err != nil {
				return err
			}
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", data); err != nil {
			return err
		}
		return control.Flush()
	}
	_ = control.SetWriteDeadline(time.Now().Add(s.Settings.WriteTimeout))
	if err := writeHello(w, control, live, keys, snapshotSize, &seq); err != nil {
		return
	}
	for _, sub := range subs {
		for _, entry := range sub.Replay() {
			if err := write(entry); err != nil {
				return
			}
		}
	}
	events := make(chan stream.Entry)
	for _, sub := range subs {
		go func(sub *stream.Subscription) {
			for entry := range sub.Events {
				select {
				case events <- entry:
				case <-r.Context().Done():
					return
				}
			}
		}(sub)
	}
	timer := time.NewTicker(s.Settings.KeepAlive)
	defer timer.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case entry := <-events:
			if err := write(entry); err != nil {
				return
			}
		case <-timer.C:
			_ = control.SetWriteDeadline(time.Now().Add(s.Settings.WriteTimeout))
			payload := ": keepalive\n\n"
			if live {
				payload = fmt.Sprintf("data: {\"type\":\"ping\",\"seq\":%d,\"ts\":%d}\n\n", seq, time.Now().UnixMilli())
				seq++
			}
			if _, err := io.WriteString(w, payload); err != nil {
				return
			}
			if err := control.Flush(); err != nil {
				return
			}
		}
	}
}

// writeHello 只在 V1.1 流端点写连接级 hello；交易与盘口流保持原协议。
func writeHello(
	w io.Writer,
	control *http.ResponseController,
	live bool,
	keys []stream.Key,
	snapshotSize int,
	seq *int64,
) error {
	if !live {
		_ = control.SetWriteDeadline(time.Now().Add(5 * time.Second))
		if _, err := io.WriteString(w, "retry: 2000\n\n"); err != nil {
			return err
		}
		return control.Flush()
	}
	instruments := make([]string, 0, len(keys))
	for _, key := range keys {
		instruments = append(instruments, model.InstrumentID(key.Market, key.Symbol))
	}
	payload, err := json.Marshal(struct {
		Type         string   `json:"type"`
		Seq          int64    `json:"seq"`
		Ts           int64    `json:"ts"`
		Instruments  []string `json:"instruments"`
		SnapshotSize int      `json:"snapshotSize"`
	}{"hello", *seq, time.Now().UnixMilli(), instruments, snapshotSize})
	if err != nil {
		return err
	}
	*seq = *seq + 1
	if _, err := fmt.Fprintf(w, "data: %s\n\n", payload); err != nil {
		return err
	}
	return control.Flush()
}

// stampFrame 在流边界补齐连接级信封；帧内容由业务层生成，不在这里解释语义。
func stampFrame(data []byte, seq int64) []byte {
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(data, &payload); err != nil {
		return data
	}
	payload["seq"], _ = json.Marshal(seq)
	payload["ts"], _ = json.Marshal(time.Now().UnixMilli())
	out, err := json.Marshal(payload)
	if err != nil {
		return data
	}
	return out
}

// archive 流式返回日聚合成交，只有终止 end.complete=true 表示完整读取成功。
func (s *Server) archive(w http.ResponseWriter, r *http.Request) {
	market, ok := queryMarket(w, r)
	if !ok {
		return
	}
	symbol, ok := querySymbol(w, r)
	if !ok {
		return
	}
	date := r.URL.Query().Get("date")
	day, err := time.Parse("2006-01-02", date)
	if err != nil || !day.Before(time.Now().UTC().Truncate(24*time.Hour)) {
		failure(w, "INVALID_REQUEST", "date 必须是 UTC 已结束日期 YYYY-MM-DD", 400, 0)
		return
	}
	filename, err := s.Client.Archive(r.Context(), market, symbol, date)
	if err != nil {
		upstream(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/x-ndjson; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	control := http.NewResponseController(w)
	encoder := json.NewEncoder(w)
	count := 0
	write := func(value any) error {
		_ = control.SetWriteDeadline(time.Now().Add(s.Settings.WriteTimeout))
		return encoder.Encode(value)
	}
	if err := write(map[string]any{"type": "begin", "sourceId": model.SourceID, "market": market, "symbol": symbol, "date": date, "kind": "aggregated", "volumeUnit": "baseAsset"}); err != nil {
		return
	}
	err = binance.ReadArchive(r.Context(), filename, market, date, func(t model.Trade) error {
		if err := write(map[string]any{"type": "trade", "trade": t}); err != nil {
			return err
		}
		count++
		if count%1000 == 0 {
			return control.Flush()
		}
		return nil
	})
	if err != nil {
		_ = write(map[string]any{"type": "error", "complete": false, "code": "ARCHIVE_READ_FAILED", "message": err.Error()})
		_ = control.Flush()
		return
	}
	_ = write(map[string]any{"type": "end", "complete": true, "count": count})
	_ = control.Flush()
}

// funding 返回永续资金费率历史；现货没有等价概念，明确拒绝而不是返回空数组。
func (s *Server) funding(w http.ResponseWriter, r *http.Request) {
	market, ok := queryMarket(w, r)
	if !ok {
		return
	}
	if market != model.MarketPerp {
		failure(w, "UNSUPPORTED_CAPABILITY", "资金费率只存在于永续市场", 400, 0)
		return
	}
	symbol, ok := querySymbol(w, r)
	if !ok {
		return
	}
	limit := 1
	if raw := r.URL.Query().Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 1000 {
			failure(w, "INVALID_REQUEST", "limit 为 1–1000", 400, 0)
			return
		}
		limit = n
	}
	current, err := s.Client.PremiumIndex(r.Context(), market, symbol)
	if err != nil {
		upstream(w, err)
		return
	}
	history, err := s.Client.FundingRate(r.Context(), market, symbol, limit)
	if err != nil {
		upstream(w, err)
		return
	}
	success(w, map[string]any{"instrumentId": model.InstrumentID(market, symbol), "market": market, "markPrice": current.MarkPrice, "rate": current.Rate, "nextFundingAt": current.NextFundingAt, "timestamp": current.Timestamp, "items": history})
}

// openInterest 返回永续未平仓量快照，单位为基础资产。
func (s *Server) openInterest(w http.ResponseWriter, r *http.Request) {
	market, ok := queryMarket(w, r)
	if !ok {
		return
	}
	if market != model.MarketPerp {
		failure(w, "UNSUPPORTED_CAPABILITY", "未平仓量只存在于永续市场", 400, 0)
		return
	}
	symbol, ok := querySymbol(w, r)
	if !ok {
		return
	}
	current, err := s.Client.OpenInterest(r.Context(), market, symbol)
	if err != nil {
		upstream(w, err)
		return
	}
	success(w, map[string]any{"instrumentId": model.InstrumentID(market, symbol), "market": market, "size": current.Size, "volumeUnit": "baseAsset", "timestamp": current.Timestamp})
}
