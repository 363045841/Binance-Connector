// Package model 定义对外 v2 行情、成交和订单簿契约。
package model

import (
	"fmt"
	"math"
	"strconv"
	"strings"
)

const SourceID = "binance"

// periodMapping 是周期翻译表的唯一条目：规范周期与 Binance 原生 interval 一一对应。
type periodMapping struct {
	period   string
	interval string
}

// periodMappings 是唯一周期事实来源，按规范周期由细到粗排列；能力声明和请求映射都从它派生。
var periodMappings = []periodMapping{
	{"1", "1m"},
	{"3", "3m"},
	{"5", "5m"},
	{"15", "15m"},
	{"30", "30m"},
	{"60", "1h"},
	{"120", "2h"},
	{"240", "4h"},
	{"360", "6h"},
	{"480", "8h"},
	{"720", "12h"},
	{"D", "1d"},
	{"3D", "3d"},
	{"W", "1w"},
	{"M", "1M"},
}

// Periods 是 periodMappings 的只读索引；请求路径通过它把规范周期转换为 Binance interval。
var Periods = func() map[string]string {
	periods := make(map[string]string, len(periodMappings))
	for _, mapping := range periodMappings {
		periods[mapping.period] = mapping.interval
	}
	return periods
}()

// PeriodNames 是由同一张翻译表派生的能力声明顺序，禁止再单独维护周期字面量列表。
var PeriodNames = func() []string {
	names := make([]string, 0, len(periodMappings))
	for _, mapping := range periodMappings {
		names = append(names, mapping.period)
	}
	return names
}()

// Bar 为图表 v2 数值 K 线，volume 使用基础资产数量。
type Bar struct {
	Timestamp int64   `json:"timestamp"`
	Open      float64 `json:"open"`
	High      float64 `json:"high"`
	Low       float64 `json:"low"`
	Close     float64 `json:"close"`
	Volume    float64 `json:"volume"`
	Turnover  float64 `json:"turnover"`
}

// Trade 保留十进制字符串和字符串 ID，避免前端精度丢失；Side 是主动方向。
type Trade struct {
	TradeID         string `json:"tradeId"`
	Timestamp       int64  `json:"timestamp"`
	Price           string `json:"price"`
	TimestampMicros string `json:"timestampMicros,omitempty"`
	Size            string `json:"size"`
	QuoteSize       string `json:"quoteSize,omitempty"`
	Side            string `json:"side"`
	SideSource      string `json:"sideSource"`
	IsBuyerMaker    bool   `json:"isBuyerMaker"`
	Kind            string `json:"kind"`
	FirstTradeID    string `json:"firstTradeId,omitempty"`
	LastTradeID     string `json:"lastTradeId,omitempty"`
}

// Level 是价格与绝对挂单数量，数量为零表示删除该价位。
type Level [2]string

// Frame 为 SSE 帧；盘口序号与 SSE 回放 ID 属于不同身份空间。
type Frame struct {
	Type           string        `json:"type"`
	State          string        `json:"state,omitempty"`
	SourceID       string        `json:"sourceId"`
	Market         string        `json:"market"`
	Symbol         string        `json:"symbol,omitempty"`
	InstrumentID   string        `json:"instrumentId,omitempty"`
	Timestamp      int64         `json:"timestamp,omitempty"`
	Trades         []Trade       `json:"trades,omitempty"`
	Bar            *Bar          `json:"bar,omitempty"`
	Quote          *Quote        `json:"quote,omitempty"`
	Bars           []Bar         `json:"bars"`
	Period         string        `json:"period,omitempty"`
	BarAggregation string        `json:"aggregation,omitempty"`
	FirstUpdateID  string        `json:"firstUpdateId,omitempty"`
	LastUpdateID   string        `json:"lastUpdateId,omitempty"`
	Bids           []Level       `json:"bids"`
	Asks           []Level       `json:"asks"`
	Complete       *bool         `json:"complete,omitempty"`
	Code           string        `json:"code,omitempty"`
	Message        string        `json:"message,omitempty"`
	FromID         string        `json:"fromId,omitempty"`
	ToID           string        `json:"toId,omitempty"`
	Funding        *Funding      `json:"funding,omitempty"`
	OpenInterest   *OpenInterest `json:"openInterest,omitempty"`
}

// Quote 是报价帧载荷；涨跌幅由消费端按昨收派生。
type Quote struct {
	Last      float64 `json:"last"`
	PrevClose float64 `json:"prevClose"`
	Timestamp int64   `json:"timestamp"`
}

// Funding 是永续资金费率快照；资金费率只属永续市场，现货帧不填充。
type Funding struct {
	Rate          string `json:"rate"`
	MarkPrice     string `json:"markPrice"`
	NextFundingAt int64  `json:"nextFundingAt,omitempty"`
	Timestamp     int64  `json:"timestamp,omitempty"`
}

// OpenInterest 是永续未平仓合约量快照，单位为基础资产。
type OpenInterest struct {
	Size      string `json:"size"`
	Timestamp int64  `json:"timestamp,omitempty"`
}

// NewFrame 填充所有流共用的来源身份；instrumentId 是协议里的稳定身份。
func NewFrame(kind, market, symbol string) Frame {
	return Frame{Type: kind, SourceID: SourceID, Market: market, Symbol: symbol, InstrumentID: InstrumentID(market, symbol)}
}

// LiveBarsFrame 构造实时 K 线帧：身份是 instrumentId，周期属于连接参数。
func LiveBarsFrame(kind, market, symbol string) Frame {
	frame := NewFrame(kind, market, symbol)
	frame.Symbol = ""
	return frame
}

// Instrument 为 v2 品种目录的稳定标识及最小价格/数量步长。
type Instrument struct {
	ID             string            `json:"id"`
	SourceID       string            `json:"sourceId"`
	Symbol         string            `json:"symbol"`
	Name           string            `json:"name"`
	InstrumentType string            `json:"instrumentType"`
	Exchange       string            `json:"exchange"`
	MarketModelID  string            `json:"marketModelId"`
	Currency       string            `json:"currency"`
	TickSize       float64           `json:"tickSize"`
	LotSize        float64           `json:"lotSize"`
	ProviderRef    map[string]string `json:"providerRef"`
	Capabilities   map[string]any    `json:"capabilities"`
}

// Capabilities 明确区分报价与真实成交，历史归档与实时分页均公开声明。
// instrumentTypes 描述整个源（现货 + 永续）覆盖的类别：前端能力清单按源保存，
// 且探针默认打到现货，少声明一类就会让该类别的品种在路由阶段被挡掉。
func Capabilities() map[string]any {
	return map[string]any{
		"instrumentTypes": InstrumentTypes(),
		"bars":            map[string]any{"periods": PeriodNames, "adjustments": []string{"none"}},
		"aggregations":    []string{"original"},
		"liveBars":        true, "depth": true,
		"trades":    map[string]any{"recent": true, "historyById": true, "archive": true, "live": true, "raw": true, "aggregated": true, "aggressorSide": "exchange", "volumeUnit": "baseAsset"},
		"footprint": map[string]any{"history": true, "live": true},
	}
}

// PerpCapabilities 在现货能力之上补充永续独有的资金费率与未平仓量。
func PerpCapabilities() map[string]any {
	out := Capabilities()
	out["funding"] = true
	out["openInterest"] = true
	return out
}

// MarketModel 返回请求市场的完整 v2 声明；现货与永续都是 UTC 自然日。
func MarketModel(market string) map[string]any {
	id := MarketModelSpot
	if market == MarketPerp {
		id = MarketModelPerp
	}
	return map[string]any{
		"id":                    id,
		"timeZone":              "UTC",
		"dayBoundary":           map[string]any{"time": "00:00", "zone": "UTC"},
		"sessions":              []map[string]any{{"open": 0, "close": 1440}},
		"slotMinutes":           1,
		"defaultAggregation":    "original",
		"supportedAggregations": []string{"original"},
		"pageLimit":             1000,
		"tradingDays":           []int{0, 1, 2, 3, 4, 5, 6},
	}
}

// Symbol 规范化交易对，并禁止其改变上游路径和订阅语义。
func Symbol(value string) (string, error) {
	s := strings.ToUpper(strings.TrimSpace(value))
	if len(s) < 2 || len(s) > 40 {
		return "", fmt.Errorf("symbol 长度必须为 2–40")
	}
	for _, c := range s {
		if !(c >= 'A' && c <= 'Z') && !(c >= '0' && c <= '9') {
			return "", fmt.Errorf("symbol 只支持 ASCII 字母和数字")
		}
	}
	return s, nil
}

// Number 验证上游十进制数并转换图表需要的有限浮点数。
func Number(value string) (float64, error) {
	v, err := strconv.ParseFloat(value, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
		return 0, fmt.Errorf("无效非负数 %q", value)
	}
	return v, nil
}

// NewTrade 显式映射 buyer maker 到主动卖，保留原始交易标记。
func NewTrade(id, timestamp int64, price, size, quote string, buyerMaker bool, kind string) (Trade, error) {
	p, err := Number(price)
	if err != nil || p <= 0 {
		return Trade{}, fmt.Errorf("无效成交价格")
	}
	q, err := Number(size)
	if err != nil || q <= 0 || id < 0 || timestamp <= 0 {
		return Trade{}, fmt.Errorf("无效成交数量或身份")
	}
	side := "buy"
	if buyerMaker {
		side = "sell"
	}
	return Trade{TradeID: strconv.FormatInt(id, 10), Timestamp: timestamp, Price: price, Size: size, QuoteSize: quote, Side: side, SideSource: "exchange", IsBuyerMaker: buyerMaker, Kind: kind}, nil
}
