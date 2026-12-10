// 本文件按时间范围扫描聚合成交：历史日读归档，当日按 aggTrades 游标顺扫。
// 逐笔范围查询与足迹聚合共用同一份扫描逻辑，避免两套分页/边界判断漂移。
package binance

import (
	"binanceconnector/internal/model"
	"binanceconnector/internal/protocol"
	"context"
	"fmt"
	"net/url"
	"strconv"
	"time"
)

const maxRangeTrades = 250000
const maxRangePages = 250

// forEachTrade 顺序扫描 [from, to) 内的聚合成交；回调返回错误时立即停止。
func (c *Client) forEachTrade(
	ctx context.Context,
	market, symbol string,
	from, to int64,
	fn func(model.Trade) error,
) error {
	today := time.Now().UTC().Truncate(24 * time.Hour)
	for day := time.UnixMilli(from).UTC().Truncate(24 * time.Hour); day.UnixMilli() < to; day = day.Add(24 * time.Hour) {
		if day.Before(today) {
			date := day.Format("2006-01-02")
			path, err := c.Archive(ctx, market, symbol, date)
			if err != nil {
				return err
			}
			if err := ReadArchive(ctx, path, market, date, func(t model.Trade) error {
				if t.Timestamp < from || t.Timestamp >= to {
					return nil
				}
				return fn(t)
			}); err != nil {
				return err
			}
			continue
		}
		start := from
		if start < day.UnixMilli() {
			start = day.UnixMilli()
		}
		// aggTrades 返回的首个聚合成交 ID 提供时间到游标的精确落点。
		var seed []model.Trade
		for window := start; window < to && len(seed) == 0; {
			end := window + time.Hour.Milliseconds()
			if end > to {
				end = to
			}
			var err error
			seed, err = c.AggTrades(ctx, market, symbol, url.Values{"startTime": {strconv.FormatInt(window, 10)}, "endTime": {strconv.FormatInt(end-1, 10)}, "limit": {"1"}})
			if err != nil {
				return err
			}
			window = end
		}
		if len(seed) == 0 {
			continue
		}
		next, err := strconv.ParseInt(seed[0].TradeID, 10, 64)
		if err != nil {
			return err
		}
		done := false
		for page := 0; page < maxRangePages; page++ {
			trades, err := c.AggTrades(ctx, market, symbol, url.Values{"fromId": {strconv.FormatInt(next, 10)}, "limit": {"1000"}})
			if err != nil {
				return err
			}
			if len(trades) == 0 {
				return fmt.Errorf("聚合成交分页未能覆盖范围尾部")
			}
			for _, t := range trades {
				id, err := strconv.ParseInt(t.TradeID, 10, 64)
				if err != nil {
					return err
				}
				if id != next {
					return fmt.Errorf("聚合成交不连续: expected %d got %d", next, id)
				}
				next++
				if t.Timestamp >= to {
					done = true
					break
				}
				if t.Timestamp < from {
					continue
				}
				if err := fn(t); err != nil {
					return err
				}
			}
			if done || len(trades) < 1000 {
				done = true
				break
			}
		}
		if !done {
			return &protocol.Error{Code: protocol.ResourceExhausted, Message: "成交时间范围超过分页预算，请缩小图表范围"}
		}
	}
	return nil
}

// TradeRange 读取时间范围内的聚合成交；超过单次预算时明确拒绝，不静默截断。
func (c *Client) TradeRange(ctx context.Context, market, symbol string, from, to int64) ([]model.Trade, error) {
	result := make([]model.Trade, 0)
	err := c.forEachTrade(ctx, market, symbol, from, to, func(t model.Trade) error {
		if len(result) >= maxRangeTrades {
			return &protocol.Error{Code: protocol.ResourceExhausted, Message: fmt.Sprintf("成交范围超过 %d 笔，请缩小图表范围", maxRangeTrades)}
		}
		result = append(result, t)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}
