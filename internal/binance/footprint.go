// 本文件把聚合成交按「bar × 价格档位 × 主动方向」累计，供足迹图直接渲染。
// 价格与成交量全程使用十进制有理数，避免浮点累积误差；档位宽度由调用方显式给出。
package binance

import (
	"binanceconnector/internal/model"
	"binanceconnector/internal/protocol"
	"context"
	"fmt"
	"math/big"
	"sort"
	"strings"
	"time"
)

// maxFootprintRanges 限制单次请求的 bar 数量，保证一次扫描的区间集合可控。
const maxFootprintRanges = 512

// maxFootprintTrades 限制单次扫描的成交笔数，超限时明确拒绝而不是静默截断。
const maxFootprintTrades = 500000

// maxFootprintSpan 限制单次请求覆盖的时间跨度，防止误查多年归档。
const maxFootprintSpan = 7 * 24 * time.Hour

// footprintTotals 是单个价格档位的累计值；成交额仅在需要时输出。
type footprintTotals struct {
	bid         *big.Rat
	ask         *big.Rat
	bidTurnover *big.Rat
	askTurnover *big.Rat
}

// newFootprintTotals 创建零值累计器，避免多处 nil 判断。
func newFootprintTotals() *footprintTotals {
	return &footprintTotals{bid: new(big.Rat), ask: new(big.Rat), bidTurnover: new(big.Rat), askTurnover: new(big.Rat)}
}

// decimalScale 返回十进制字符串的小数位数；档位价格按该精度输出。
func decimalScale(value string) int {
	dot := strings.IndexByte(value, '.')
	if dot < 0 {
		return 0
	}
	return len(value) - dot - 1
}

// parsePositiveRat 解析严格大于 0 的十进制数；非法输入直接报错。
func parsePositiveRat(value string) (*big.Rat, error) {
	rat, ok := new(big.Rat).SetString(value)
	if !ok || rat.Sign() <= 0 {
		return nil, fmt.Errorf("无效的正数 %q", value)
	}
	return rat, nil
}

// formatRat 输出定点十进制并去掉尾随 0；不做浮点转换。
func formatRat(value *big.Rat, scale int) string {
	text := value.FloatString(scale)
	if strings.ContainsRune(text, '.') {
		text = strings.TrimRight(text, "0")
		text = strings.TrimRight(text, ".")
	}
	if text == "" || text == "-0" {
		return "0"
	}
	return text
}

// footprintTier 返回 floor(price / rowSize)，即价格所属档位索引。
func footprintTier(price, rowSize *big.Rat) *big.Int {
	quotient := new(big.Rat).Quo(price, rowSize)
	return new(big.Int).Quo(quotient.Num(), quotient.Denom())
}

// validateFootprintRanges 校验区间有序、不重叠且跨度受控；返回整段扫描边界。
func validateFootprintRanges(ranges []model.FootprintRange) (int64, int64, error) {
	if len(ranges) == 0 || len(ranges) > maxFootprintRanges {
		return 0, 0, fmt.Errorf("price ranges 数量必须在 1–%d 之间", maxFootprintRanges)
	}
	now := time.Now().UnixMilli()
	previousTo := int64(0)
	for index, item := range ranges {
		if item.From <= 0 || item.To <= item.From {
			return 0, 0, fmt.Errorf("ranges[%d] 必须是有效的左闭右开区间", index)
		}
		if item.To > now+10_000 {
			return 0, 0, fmt.Errorf("ranges[%d].to 不能位于未来", index)
		}
		if index > 0 && item.From < previousTo {
			return 0, 0, fmt.Errorf("ranges 必须按时间升序且互不重叠")
		}
		previousTo = item.To
	}
	from := ranges[0].From
	to := ranges[len(ranges)-1].To
	if to-from > maxFootprintSpan.Milliseconds() {
		return 0, 0, fmt.Errorf("足迹查询跨度不能超过 7 天")
	}
	return from, to, nil
}

// Footprint 扫描区间内的成交并按价格档位累计，返回与请求一一对应的 bar 聚合。
// 前端只接收聚合结果，不再搬运逐笔成交。
func (c *Client) Footprint(
	ctx context.Context,
	market, symbol string,
	ranges []model.FootprintRange,
	rowSizeText string,
) (model.FootprintSeries, error) {
	from, to, err := validateFootprintRanges(ranges)
	if err != nil {
		return model.FootprintSeries{}, protocol.New(protocol.InvalidRequest, err.Error())
	}
	rowSize, err := parsePositiveRat(rowSizeText)
	if err != nil {
		return model.FootprintSeries{}, protocol.Newf(protocol.InvalidRequest, "rowSize 无效: %v", err)
	}
	rowScale := decimalScale(rowSizeText)

	frames := make([]map[string]*footprintTotals, len(ranges))
	for index := range frames {
		frames[index] = make(map[string]*footprintTotals)
	}
	scanned := 0
	rangeIndex := 0
	err = c.forEachTrade(ctx, market, symbol, from, to, func(trade model.Trade) error {
		for rangeIndex < len(ranges) && trade.Timestamp >= ranges[rangeIndex].To {
			rangeIndex++
		}
		if rangeIndex == len(ranges) {
			return nil
		}
		if trade.Timestamp < ranges[rangeIndex].From {
			return nil
		}
		scanned++
		if scanned > maxFootprintTrades {
			return &protocol.Error{Code: protocol.ResourceExhausted, Message: fmt.Sprintf("足迹范围超过 %d 笔成交，请缩小图表范围", maxFootprintTrades)}
		}
		price, err := parsePositiveRat(trade.Price)
		if err != nil {
			return fmt.Errorf("成交价格无效: %w", err)
		}
		size, err := parsePositiveRat(trade.Size)
		if err != nil {
			return fmt.Errorf("成交数量无效: %w", err)
		}
		tier := footprintTier(price, rowSize)
		key := tier.String()
		totals := frames[rangeIndex][key]
		if totals == nil {
			totals = newFootprintTotals()
			frames[rangeIndex][key] = totals
		}
		turnover := new(big.Rat).Mul(price, size)
		if trade.Side == "buy" {
			totals.ask.Add(totals.ask, size)
			totals.askTurnover.Add(totals.askTurnover, turnover)
		} else {
			totals.bid.Add(totals.bid, size)
			totals.bidTurnover.Add(totals.bidTurnover, turnover)
		}
		return nil
	})
	if err != nil {
		return model.FootprintSeries{}, err
	}

	bars := make([]model.FootprintBar, len(ranges))
	for index, span := range ranges {
		bars[index] = buildFootprintBar(span, frames[index], rowSize, rowScale)
	}
	return model.FootprintSeries{
		RowSize:    formatRat(rowSize, rowScale),
		VolumeUnit: "baseAsset",
		Applied:    model.FootprintRange{From: from, To: to},
		Bars:       bars,
	}, nil
}

// buildFootprintBar 把一个区间内的档位累计排序并格式化；只输出非零档位。
func buildFootprintBar(
	span model.FootprintRange,
	frame map[string]*footprintTotals,
	rowSize *big.Rat,
	rowScale int,
) model.FootprintBar {
	tiers := make([]*big.Int, 0, len(frame))
	for key := range frame {
		tier, ok := new(big.Int).SetString(key, 10)
		if ok {
			tiers = append(tiers, tier)
		}
	}
	sort.Slice(tiers, func(left, right int) bool { return tiers[left].Cmp(tiers[right]) < 0 })

	cells := make([]model.FootprintCell, 0, len(tiers))
	for _, tier := range tiers {
		totals := frame[tier.String()]
		if totals == nil {
			continue
		}
		price := new(big.Rat).Mul(new(big.Rat).SetInt(tier), rowSize)
		cells = append(cells, model.FootprintCell{
			Tier:        tier.String(),
			Price:       formatRat(price, rowScale),
			Bid:         formatRat(totals.bid, 8),
			Ask:         formatRat(totals.ask, 8),
			BidTurnover: formatRat(totals.bidTurnover, 16),
			AskTurnover: formatRat(totals.askTurnover, 16),
		})
	}
	return model.FootprintBar{
		Timestamp: span.From,
		From:      span.From,
		To:        span.To,
		Cells:     cells,
	}
}
