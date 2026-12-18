// Package server 提供 v2 行情 REST、SSE 与历史成交 NDJSON，所有流共用 Hub。
// 同一 Binance 源下的现货（spot）与 USDT-M 永续（perp）是两个市场：
// 品种 ID 前缀（binance:spot: / binance:perp:）是唯一身份来源，
// 查询参数 market 只在没有品种 ID 可用的端点（如单 symbol 流）上使用。
package server

import (
	"context"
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

	"binanceconnector/internal/budget"
	"binanceconnector/internal/config"
	"binanceconnector/internal/model"
	"binanceconnector/internal/network"
	"binanceconnector/internal/protocol"
	"binanceconnector/internal/stream"
)

const prefix = "/api/v" + protocol.Version + "/market-data"

// MarketData 是 server 依赖的行情能力；由 binance.Client 实现。
// server 只依赖这组能力，不直接接触上游传输、盘口或归档的内部类型。
type MarketData interface {
	Ping(ctx context.Context, market string) error
	Instruments(ctx context.Context, market string) ([]model.Instrument, error)
	Bars(ctx context.Context, market, symbol, period string, limit int, before *int64) ([]model.Bar, error)
	Trades(ctx context.Context, market, symbol string, fromID *int64, limit int) ([]model.Trade, error)
	AggTrades(ctx context.Context, market, symbol string, query url.Values) ([]model.Trade, error)
	TradeRange(ctx context.Context, market, symbol string, from, to int64) ([]model.Trade, error)
	Footprint(ctx context.Context, market, symbol string, ranges []model.FootprintRange, rowSize string) (model.FootprintSeries, error)
	DepthFrame(ctx context.Context, market, symbol string, limit, maxLevels int) (model.Frame, error)
	PremiumIndex(ctx context.Context, market, symbol string) (model.Funding, error)
	FundingRate(ctx context.Context, market, symbol string, limit int) ([]model.Funding, error)
	OpenInterest(ctx context.Context, market, symbol string) (model.OpenInterest, error)
	Archive(ctx context.Context, market, symbol, date string) (string, error)
	ReadArchiveTrades(ctx context.Context, filename, market, date string, emit func(model.Trade) error) error
	Run(ctx context.Context, key stream.Key, topic *stream.Topic)
	Close()
	TestNetwork(ctx context.Context, cfg network.Config) protocol.ConnectorNetworkTestResult
}

// Server 持有依赖与路由；关闭流资源与 HTTP 监听分别由 main 编排。
type Server struct {
	Client   MarketData
	Hub      *stream.Hub
	Settings config.Settings
	handler  http.Handler
}

// New 装配标准库路由；成交与深度扩展不复用旧版 /api/binance 路径。
func New(c MarketData, s config.Settings) *Server {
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
		failure(w, protocol.NotFound, "接口不存在或请求方法不匹配")
	})
	// 预算是唯一时钟，包在日志外层；CORS 拒绝与兜底 404 同样受预算与日志覆盖。
	dataHandler := server.budget(failureLogger(server.cors(mux)))
	control := network.NewHandler(s.Network, c.TestNetwork)
	server.handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/v2/connector/") {
			control.ServeHTTP(w, r)
			return
		}
		dataHandler.ServeHTTP(w, r)
	})
	return server
}

// ServeHTTP 实现可供 httptest 和生产共享的 Handler。
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.handler.ServeHTTP(w, r) }

// Close 释放共享订阅及上游连接。
func (s *Server) Close() { s.Hub.Close(); s.Client.Close() }

// budget 为一次请求发放唯一的时间预算。流式端点不设截止时间：
// 它们的生命周期由连接本身决定，不是一次请求的耗时。
func (s *Server) budget(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		class, ok := requestClass(r.URL.Path)
		if !ok {
			next.ServeHTTP(w, r)
			return
		}
		limit := s.Settings.Budgets.For(class)
		// 调用方只能缩小预算，不能放大，避免把上游压力转嫁给服务端。
		if raw := r.Header.Get(budget.Header); raw != "" {
			if ms, err := strconv.Atoi(raw); err == nil && ms > 0 {
				if declared := time.Duration(ms) * time.Millisecond; declared < limit {
					limit = declared
				}
			}
		}
		ctx, _, cancel := budget.Start(r.Context(), limit)
		defer cancel()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// requestClass 把路由映射到预算档位；流式端点返回 false 表示不设总 deadline。
func requestClass(path string) (budget.Class, bool) {
	switch {
	case strings.HasSuffix(path, "/stream"), strings.HasSuffix(path, "/quotes"):
		return "", false
	case strings.HasSuffix(path, "/trades/archive"):
		return budget.Archive, true
	case strings.HasSuffix(path, "/trades/range"), strings.HasSuffix(path, "/footprint/range"):
		return budget.Range, true
	default:
		return budget.Interactive, true
	}
}

// cors 放行本机页面与显式配置的外部来源，并在 PNA 预检上补充允许头。
func (s *Server) cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		if origin != "" {
			if !s.allowedOrigin(origin) {
				failure(w, protocol.AccessDenied, "来源未放行，请通过 BINANCE_ALLOWED_ORIGINS 配置")
				return
			}
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Add("Vary", "Origin")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Last-Event-ID, "+budget.Header)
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

// success 写出 v2 成功 envelope。
func success(w http.ResponseWriter, data any) { protocol.WriteSuccess(w, data) }

// failure 按错误码目录写出失败 envelope；状态码与 Retry-After 不再由调用方决定。
func failure(w http.ResponseWriter, code protocol.Code, message string) {
	protocol.WriteError(w, protocol.New(code, message))
}

// upstream 保留协议错误语义；取消的请求不写响应，超时统一映射为 TIMEOUT。
func upstream(w http.ResponseWriter, err error) {
	var perr *protocol.Error
	if errors.As(err, &perr) {
		protocol.WriteError(w, perr)
		return
	}
	if errors.Is(err, context.Canceled) {
		return
	}
	if errors.Is(err, context.DeadlineExceeded) {
		failure(w, protocol.Timeout, "请求超出预算")
		return
	}
	failure(w, protocol.UpstreamUnavailable, err.Error())
}

// decode 拒绝超大、未知字段或拼接多个 JSON 的请求。
func decode(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		failure(w, protocol.InvalidRequest, err.Error())
		return false
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		failure(w, protocol.InvalidRequest, "请求只能包含一个 JSON")
		return false
	}
	return true
}

// resolveInstrument 校验来源与协议品种引用，市场只由稳定 ID 前缀决定；
// providerRef 若出现必须与 ID 一致，不是第二套真相。
func resolveInstrument(source string, instrument protocol.InstrumentReference) (market, symbol string, err error) {
	if source != model.SourceID {
		return "", "", fmt.Errorf("sourceId 必须为 binance")
	}
	market, symbol, ok := model.SymbolFromInstrumentID(instrument.Id)
	if !ok {
		return "", "", fmt.Errorf("instrument.id 必须为 binance:spot:<symbol> 或 binance:perp:<symbol>")
	}
	if raw, ok := instrument.ProviderRef["market"]; ok && raw != market {
		return "", "", fmt.Errorf("providerRef.market 与 instrument.id 的市场不一致")
	}
	if value, ok := instrument.ProviderRef["symbol"]; ok && value != symbol {
		return "", "", fmt.Errorf("providerRef.symbol 与 symbol 不一致")
	}
	return market, symbol, nil
}

// protocolStringPtr 返回字符串指针，供协议可选文本字段使用。
func protocolStringPtr(value string) *string { return &value }

// protocolSourceCapabilities 构造协议生成的源级能力声明。
func protocolSourceCapabilities() protocol.SourceCapabilities {
	periods := make([]protocol.KLinePeriod, 0, len(model.PeriodNames))
	for _, period := range model.PeriodNames {
		periods = append(periods, protocol.KLinePeriod(period))
	}
	instrumentTypes := make([]protocol.InstrumentType, 0, 9)
	for _, instrumentType := range model.InstrumentTypes() {
		instrumentTypes = append(instrumentTypes, protocol.InstrumentType(instrumentType))
	}
	return protocol.SourceCapabilities{
		InstrumentTypes: instrumentTypes,
		Bars: &protocol.BarCapability{
			Periods:     periods,
			Adjustments: []protocol.KLineAdjustment{protocol.KLineAdjustmentNone},
		},
		Aggregations: []protocol.BarAggregation{protocol.BarAggregationOriginal},
		LiveBars:     true,
		TimeShare:    false,
		Footprint:    &protocol.FootprintCapability{History: true, Live: true},
	}
}

// protocolInstrumentCapabilities 构造协议生成的品种级能力声明。
func protocolInstrumentCapabilities() protocol.InstrumentCapabilities {
	periods := make([]protocol.KLinePeriod, 0, len(model.PeriodNames))
	for _, period := range model.PeriodNames {
		periods = append(periods, protocol.KLinePeriod(period))
	}
	return protocol.InstrumentCapabilities{
		Bars: protocol.BarCapability{
			Periods:     periods,
			Adjustments: []protocol.KLineAdjustment{protocol.KLineAdjustmentNone},
		},
		TradingCalendar: false,
		TimeShare:       false,
		Footprint:       &protocol.FootprintCapability{History: true, Live: true},
	}
}

// protocolMarketModels 构造协议生成的市场模型声明。
func protocolMarketModels(market string) []protocol.MarketModel {
	id := model.MarketModelSpot
	if market == model.MarketPerp {
		id = model.MarketModelPerp
	}
	return []protocol.MarketModel{{
		Id:       id,
		TimeZone: "UTC",
		DayBoundary: protocol.DayBoundary{
			Time: "00:00",
			Zone: "UTC",
		},
		Sessions:              []protocol.SessionRange{{Open: 0, Close: 1440}},
		SlotMinutes:           1,
		DefaultAggregation:    protocol.BarAggregationOriginal,
		SupportedAggregations: []protocol.BarAggregation{protocol.BarAggregationOriginal},
		PageLimit:             1000,
		TradingDays:           []int{0, 1, 2, 3, 4, 5, 6},
	}}
}

// protocolInstrument 将内部目录条目映射为协议生成的品种描述。
func protocolInstrument(item model.Instrument) protocol.InstrumentDescriptor {
	currency := item.Currency
	tick, lot := item.TickSize, item.LotSize
	volumeUnit := protocol.VolumeUnit("baseAsset")
	ref := make(protocol.ProviderRef, len(item.ProviderRef))
	for key, value := range item.ProviderRef {
		ref[key] = value
	}
	return protocol.InstrumentDescriptor{
		Id:             item.ID,
		SourceId:       item.SourceID,
		Symbol:         item.Symbol,
		Name:           item.Name,
		InstrumentType: protocol.InstrumentType(item.InstrumentType),
		Exchange:       item.Exchange,
		MarketModelId:  item.MarketModelID,
		Currency:       &currency,
		TickSize:       &tick,
		LotSize:        &lot,
		VolumeUnit:     &volumeUnit,
		ProviderRef:    ref,
		Capabilities:   protocolInstrumentCapabilities(),
	}
}

// protocolBar 将内部 K 线映射为协议生成的 Bar。
func protocolBar(item model.Bar) protocol.Bar {
	volume, turnover := item.Volume, item.Turnover
	return protocol.Bar{
		Timestamp: int(item.Timestamp),
		Open:      item.Open,
		High:      item.High,
		Low:       item.Low,
		Close:     item.Close,
		Volume:    &volume,
		Turnover:  &turnover,
	}
}

// protocolFootprintData 将内部足迹聚合映射为清理回显后的协议响应。
func protocolFootprintData(series model.FootprintSeries) protocol.FootprintData {
	bars := make([]protocol.FootprintBar, 0, len(series.Bars))
	for _, bar := range series.Bars {
		cells := make([]protocol.FootprintCell, 0, len(bar.Cells))
		for _, cell := range bar.Cells {
			cells = append(cells, protocol.FootprintCell{
				Tier:        cell.Tier,
				Price:       cell.Price,
				Bid:         cell.Bid,
				Ask:         cell.Ask,
				BidTurnover: cell.BidTurnover,
				AskTurnover: cell.AskTurnover,
			})
		}
		bars = append(bars, protocol.FootprintBar{Timestamp: int(bar.Timestamp), Cells: cells})
	}
	return protocol.FootprintData{Bars: bars}
}

// probe 报告真实 REST 探测结果，不把本机启动等同于上游可用。
func (s *Server) probe(w http.ResponseWriter, r *http.Request) {
	market, ok := queryMarket(w, r)
	if !ok {
		return
	}
	status := protocol.MarketDataStatusOnline
	message := fmt.Sprintf("Binance %s REST 可达；流连接状态由 SSE status 报告", market)
	if err := s.Client.Ping(r.Context(), market); err != nil {
		status = protocol.MarketDataStatusOffline
		message = err.Error()
	}
	success(w, protocol.ProbeData{
		ProtocolVersion: protocol.ProtocolVersionA2,
		Status:          status,
		CheckedAt:       int(time.Now().UnixMilli()),
		Message:         protocolStringPtr(message),
		MarketModels:    protocolMarketModels(market),
		Capabilities:    protocolSourceCapabilities(),
	})
}

// search 搜索品种目录；market 为空时合并全部市场，显式声明时只搜该市场。
// 目录本身是跨市场的：同一代码在现货与永续各有一条独立身份，搜索必须能同时看到两者，
// 否则用户不加后缀就永远搜不到永续。任一市场查询失败即整体失败，
// 不返回半个市场的结果——那会被误读成「该品种不存在」。
func (s *Server) search(w http.ResponseWriter, r *http.Request) {
	var body protocol.InstrumentSearchRequest
	if !decode(w, r, &body) {
		return
	}
	if body.SourceId != model.SourceID || body.Limit > 100 || len(body.Keyword) > 128 {
		failure(w, protocol.InvalidRequest, "sourceId/limit/keyword 无效")
		return
	}
	// 类别过滤按源真正提供的类别求交集：本源没有请求的类别时返回空列表，
	// 既不把「本源没有该类别」当成错误，也不跳过过滤把其他类别塞回结果。
	allowed := make(map[protocol.InstrumentType]struct{}, len(body.InstrumentTypes))
	for _, instrumentType := range body.InstrumentTypes {
		allowed[instrumentType] = struct{}{}
	}
	keyword := strings.ToUpper(strings.TrimSpace(body.Keyword))
	markets := model.Markets()
	matches := make([]protocol.InstrumentDescriptor, 0, body.Limit*len(markets))
	for _, market := range markets {
		items, err := s.Client.Instruments(r.Context(), market)
		if err != nil {
			upstream(w, err)
			return
		}
		for _, item := range items {
			_, allowedType := allowed[protocol.InstrumentType(item.InstrumentType)]
			if len(allowed) > 0 && !allowedType {
				continue
			}
			if strings.Contains(item.Symbol, keyword) || strings.Contains(strings.ToUpper(item.Name), keyword) {
				matches = append(matches, protocolInstrument(item))
			}
		}
	}
	// 合并后按代码排序再截断，稳定排序保留市场声明顺序（现货在前）。
	sort.SliceStable(matches, func(i, j int) bool { return matches[i].Symbol < matches[j].Symbol })
	if len(matches) > body.Limit {
		matches = matches[:body.Limit]
	}
	success(w, protocol.InstrumentSearchData{Items: matches})
}

// bars 获取 exclusive 游标之前的 UTC 原生历史 K 线。
func (s *Server) bars(w http.ResponseWriter, r *http.Request) {
	var body protocol.BarsRequest
	if !decode(w, r, &body) {
		return
	}
	market, symbol, err := resolveInstrument(body.SourceId, body.Instrument)
	if err != nil {
		failure(w, protocol.InvalidRequest, err.Error())
		return
	}
	period := string(body.Period)
	if _, ok := model.Periods[period]; !ok {
		failure(w, protocol.UnsupportedCapability, "不支持该周期")
		return
	}
	if body.Limit > 1000 || (body.BeforeTimestamp != nil && *body.BeforeTimestamp <= 0) {
		failure(w, protocol.InvalidRequest, "limit 必须为 1–1000，beforeTimestamp 必须为正毫秒")
		return
	}
	if body.Adjustment != protocol.KLineAdjustmentNone || body.Aggregation != protocol.BarAggregationOriginal {
		failure(w, protocol.UnsupportedCapability, "仅支持 none / original")
		return
	}
	var before *int64
	if body.BeforeTimestamp != nil {
		value := int64(*body.BeforeTimestamp)
		before = &value
	}
	items, err := s.Client.Bars(r.Context(), market, symbol, period, body.Limit, before)
	if err != nil {
		upstream(w, err)
		return
	}
	older := protocol.OlderDataStatusUnknown
	if len(items) == 0 {
		older = protocol.OlderDataStatusExhausted
	}
	bars := make([]protocol.Bar, 0, len(items))
	for _, item := range items {
		bars = append(bars, protocolBar(item))
	}
	success(w, protocol.BarsData{Items: bars, OlderData: older})
}

// trades 获取有界成交批次，raw 的游标是 tradeId，aggregated 的游标是 aggTradeId。
func (s *Server) trades(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SourceID   string                       `json:"sourceId"`
		Instrument protocol.InstrumentReference `json:"instrument"`
		Kind       string                       `json:"kind"`
		Limit      int                          `json:"limit"`
		FromID     *string                      `json:"fromId,omitempty"`
		Start      *int64                       `json:"startTime,omitempty"`
		End        *int64                       `json:"endTime,omitempty"`
	}
	if !decode(w, r, &body) {
		return
	}
	market, symbol, err := resolveInstrument(body.SourceID, body.Instrument)
	if err != nil {
		failure(w, protocol.InvalidRequest, err.Error())
		return
	}
	if body.Kind == "" {
		body.Kind = "raw"
	}
	if (body.Kind != "raw" && body.Kind != "aggregated") || body.Limit < 1 || body.Limit > 1000 {
		failure(w, protocol.InvalidRequest, "kind 为 raw/aggregated，limit 为 1–1000")
		return
	}
	var from *int64
	if body.FromID != nil {
		value, err := strconv.ParseInt(*body.FromID, 10, 64)
		if err != nil || value < 0 {
			failure(w, protocol.InvalidRequest, "fromId 必须为非负整数字符串")
			return
		}
		from = &value
	}
	if (body.Start != nil && *body.Start <= 0) || (body.End != nil && *body.End <= 0) || (body.Start != nil && body.End != nil && *body.End < *body.Start) {
		failure(w, protocol.InvalidRequest, "时间范围无效")
		return
	}
	if body.Kind == "raw" && (body.Start != nil || body.End != nil) {
		failure(w, protocol.UnsupportedCapability, "raw 使用 fromId 分页；按日期读取请使用 archive")
		return
	}
	if from != nil && (body.Start != nil || body.End != nil) {
		failure(w, protocol.InvalidRequest, "fromId 与时间范围不能混用")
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
	success(w, map[string]any{"sourceId": model.SourceID, "instrumentId": body.Instrument.Id, "market": market, "kind": body.Kind, "volumeUnit": "baseAsset", "items": items, "nextFromId": next, "coverage": map[string]any{"status": "page", "completeRange": false}})
}

// queryMarket 解析单品种端点上的市场参数；缺省为现货，未知市场直接拒绝。
func queryMarket(w http.ResponseWriter, r *http.Request) (string, bool) {
	market := r.URL.Query().Get("market")
	if market == "" {
		return model.MarketSpot, true
	}
	if !model.ValidMarket(market) {
		failure(w, protocol.InvalidRequest, "未知市场: "+market)
		return "", false
	}
	return market, true
}

// tradeRange 返回具有确定覆盖边界的原始成交，失败时不发布半份统计数据。
func (s *Server) tradeRange(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SourceID   string                       `json:"sourceId"`
		Instrument protocol.InstrumentReference `json:"instrument"`
		From       int64                        `json:"from"`
		To         int64                        `json:"to"`
	}
	if !decode(w, r, &body) {
		return
	}
	market, symbol, err := resolveInstrument(body.SourceID, body.Instrument)
	if err != nil {
		failure(w, protocol.InvalidRequest, err.Error())
		return
	}
	if body.From <= 0 || body.To <= body.From || body.To > time.Now().UnixMilli() || body.To-body.From > 7*24*time.Hour.Milliseconds() {
		failure(w, protocol.InvalidRequest, "成交时间范围必须为已发生的左闭右开区间，最多七天")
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
	var body protocol.FootprintRequest
	if !decode(w, r, &body) {
		return
	}
	market, symbol, err := resolveInstrument(body.SourceId, body.Instrument)
	if err != nil {
		failure(w, protocol.InvalidRequest, err.Error())
		return
	}
	ranges := make([]model.FootprintRange, 0, len(body.Ranges))
	for _, item := range body.Ranges {
		ranges = append(ranges, model.FootprintRange{From: int64(item.From), To: int64(item.To)})
	}
	series, err := s.Client.Footprint(r.Context(), market, symbol, ranges, body.RowSize)
	if err != nil {
		upstream(w, err)
		return
	}
	success(w, protocolFootprintData(series))
}

// querySymbol 校验单品种端点的 symbol 参数，市场由调用方用 queryMarket 取得。
func querySymbol(w http.ResponseWriter, r *http.Request) (string, bool) {
	symbol, err := model.Symbol(r.URL.Query().Get("symbol"))
	if err != nil {
		failure(w, protocol.InvalidRequest, err.Error())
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
			failure(w, protocol.InvalidRequest, "无效的 instrumentId: "+id)
			return nil, false
		}
		seen[id] = struct{}{}
		out = append(out, marketSymbol{Market: market, Symbol: symbol})
	}
	if len(out) == 0 {
		failure(w, protocol.InvalidRequest, "instruments 不能为空")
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
			failure(w, protocol.InvalidRequest, "limit 为 1–5000")
			return
		}
		limit = n
	}
	book, err := s.Client.DepthFrame(r.Context(), market, symbol, limit, s.Settings.MaxBookLevels)
	if err != nil {
		upstream(w, err)
		return
	}
	success(w, book)
}

// liveBars 复用当前图表 v2 实时 K 线 URL 与帧类型。
func (s *Server) liveBars(w http.ResponseWriter, r *http.Request) {
	instruments, ok := queryInstruments(w, r)
	if !ok {
		return
	}
	period := r.URL.Query().Get("period")
	if _, ok := model.Periods[period]; !ok {
		failure(w, protocol.UnsupportedCapability, "不支持该周期")
		return
	}
	if a := r.URL.Query().Get("aggregation"); a != "" && a != "original" {
		failure(w, protocol.UnsupportedCapability, "仅支持 original")
		return
	}
	keys := make([]stream.Key, len(instruments))
	for i, instrument := range instruments {
		keys[i] = stream.Key{Market: instrument.Market, Kind: "bars", Symbol: instrument.Symbol, Period: period}
	}
	s.sse(w, r, keys, nil, true, 1, true)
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
		failure(w, protocol.InvalidRequest, "kind 为 raw/aggregated")
		return
	}
	s.sse(w, r, []stream.Key{{Market: market, Kind: keyKind, Symbol: symbol}}, nil, false, 0, false)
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
	s.sse(w, r, []stream.Key{{Market: market, Kind: "depth", Symbol: symbol}}, nil, false, 0, false)
}

// entryMapper 把上游帧改写成下游协议帧；nil 表示原样透传。
type entryMapper func(stream.Entry) (stream.Entry, bool)

// sse 把一个或多个 topic 合并到一条 SSE 连接。
// 单流连接沿用 Last-Event-ID 续传；多流连接的游标无法用单个 ID 表达，改为重新快照。
func (s *Server) sse(w http.ResponseWriter, r *http.Request, keys []stream.Key, mapper entryMapper, live bool, snapshotSize int, sharedFrames bool) {
	if _, ok := w.(http.Flusher); !ok {
		failure(w, protocol.UnsupportedCapability, "HTTP Transport 不支持流式响应")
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
			failure(w, protocol.StreamCapacity, err.Error())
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
		_ = control.SetWriteDeadline(time.Now().Add(s.Settings.SSEWriteTimeout))
		data := entry.Data
		if live && sharedFrames {
			converted, ok := sharedStreamFrame(data, seq)
			if !ok {
				return nil
			}
			data = converted
			seq++
		} else if live {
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
	_ = control.SetWriteDeadline(time.Now().Add(s.Settings.SSEWriteTimeout))
	if err := writeHello(w, control, live, keys, snapshotSize, &seq, s.Settings.SSEWriteTimeout); err != nil {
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
			_ = control.SetWriteDeadline(time.Now().Add(s.Settings.SSEWriteTimeout))
			payload := ": keepalive\n\n"
			if live {
				ping, err := json.Marshal(protocol.PingFrame{
					Type: protocol.PingFrameTypePing,
					Seq:  int(seq),
					Ts:   int(time.Now().UnixMilli()),
				})
				if err != nil {
					return
				}
				payload = "data: " + string(ping) + "\n\n"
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

// writeHello 只在 v2 流端点写连接级 hello；交易与盘口流保持原协议。
func writeHello(
	w io.Writer,
	control *http.ResponseController,
	live bool,
	keys []stream.Key,
	snapshotSize int,
	seq *int64,
	writeTimeout time.Duration,
) error {
	if !live {
		_ = control.SetWriteDeadline(time.Now().Add(writeTimeout))
		if _, err := io.WriteString(w, "retry: 2000\n\n"); err != nil {
			return err
		}
		return control.Flush()
	}
	instruments := make([]string, 0, len(keys))
	for _, key := range keys {
		instruments = append(instruments, model.InstrumentID(key.Market, key.Symbol))
	}
	payload, err := json.Marshal(protocol.HelloFrame{
		Type:         protocol.HelloFrameTypeHello,
		Seq:          int(*seq),
		Ts:           int(time.Now().UnixMilli()),
		Instruments:  instruments,
		SnapshotSize: snapshotSize,
	})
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
// sharedStreamFrame 将共享流通道的业务帧规整为 Schema 定义的 StreamFrame。
func sharedStreamFrame(data []byte, seq int64) ([]byte, bool) {
	var raw struct {
		Type         string       `json:"type"`
		InstrumentID string       `json:"instrumentId"`
		State        string       `json:"state"`
		Bar          *model.Bar   `json:"bar"`
		Bars         []model.Bar  `json:"bars"`
		Quote        *model.Quote `json:"quote"`
		Code         string       `json:"code"`
		Message      string       `json:"message"`
	}
	if err := json.Unmarshal(data, &raw); err != nil || raw.InstrumentID == "" {
		return nil, false
	}
	ts := int(time.Now().UnixMilli())
	toStreamBar := func(bar model.Bar) protocol.StreamBar {
		volume, turnover := bar.Volume, bar.Turnover
		return protocol.StreamBar{
			Timestamp: int(bar.Timestamp),
			Open:      bar.Open,
			High:      bar.High,
			Low:       bar.Low,
			Close:     bar.Close,
			Volume:    &volume,
			Turnover:  &turnover,
		}
	}
	var frame any
	switch raw.Type {
	case "snapshot":
		bars := make([]protocol.StreamBar, 0, len(raw.Bars))
		for _, bar := range raw.Bars {
			bars = append(bars, toStreamBar(bar))
		}
		frame = protocol.SnapshotFrame{
			Type:         protocol.SnapshotFrameTypeSnapshot,
			Seq:          int(seq),
			Ts:           ts,
			InstrumentId: raw.InstrumentID,
			Bars:         bars,
		}
	case "bar", "forming", "closed":
		if raw.Bar == nil {
			return nil, false
		}
		state := raw.State
		if raw.Type == "forming" || raw.Type == "closed" {
			state = raw.Type
		}
		if state != "forming" && state != "closed" {
			return nil, false
		}
		frame = protocol.BarFrame{
			Type:         protocol.BarFrameTypeBar,
			Seq:          int(seq),
			Ts:           ts,
			InstrumentId: raw.InstrumentID,
			State:        protocol.BarFrameState(state),
			Bar:          toStreamBar(*raw.Bar),
		}
	case "quote":
		if raw.Quote == nil {
			return nil, false
		}
		frame = protocol.QuoteFrame{
			Type:         protocol.QuoteFrameTypeQuote,
			Seq:          int(seq),
			Ts:           ts,
			InstrumentId: raw.InstrumentID,
			Quote: protocol.StreamQuote{
				Last:      raw.Quote.Last,
				PrevClose: raw.Quote.PrevClose,
				Timestamp: int(raw.Quote.Timestamp),
			},
		}
	case "status":
		status := protocol.StreamStatusUpstreamError
		switch raw.Code {
		case "CONNECTED":
			status = protocol.StreamStatusLive
		case "CONNECTING":
			status = protocol.StreamStatusNoData
		}
		payload := protocol.StatusFrame{
			Type:         protocol.StatusFrameTypeStatus,
			Seq:          int(seq),
			Ts:           ts,
			InstrumentId: raw.InstrumentID,
			Status:       status,
		}
		if raw.Message != "" {
			payload.Detail = protocolStringPtr(raw.Message)
		}
		frame = payload
	default:
		return nil, false
	}
	out, err := json.Marshal(frame)
	if err != nil {
		return nil, false
	}
	return out, true
}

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
		failure(w, protocol.InvalidRequest, "date 必须是 UTC 已结束日期 YYYY-MM-DD")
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
		_ = control.SetWriteDeadline(time.Now().Add(s.Settings.SSEWriteTimeout))
		return encoder.Encode(value)
	}
	if err := write(map[string]any{"type": "begin", "sourceId": model.SourceID, "market": market, "symbol": symbol, "date": date, "kind": "aggregated", "volumeUnit": "baseAsset"}); err != nil {
		return
	}
	err = s.Client.ReadArchiveTrades(r.Context(), filename, market, date, func(t model.Trade) error {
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
		code := protocol.ArchiveUnavailable
		var perr *protocol.Error
		if errors.As(err, &perr) {
			code = perr.Code
		}
		_ = write(map[string]any{"type": "error", "complete": false, "code": string(code), "message": err.Error()})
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
		failure(w, protocol.UnsupportedCapability, "资金费率只存在于永续市场")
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
			failure(w, protocol.InvalidRequest, "limit 为 1–1000")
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
		failure(w, protocol.UnsupportedCapability, "未平仓量只存在于永续市场")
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
