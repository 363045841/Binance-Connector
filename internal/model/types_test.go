// 周期映射守卫：Periods 的值会直接作为 Binance klines 的 interval 发出，
// 写错一个键就会得到 -1120 Invalid interval，且只有用到该周期的图表才会暴露。
package model

import "testing"

// binanceIntervals 是 Binance klines 接受的全部 interval。
var binanceIntervals = map[string]bool{
	"1m": true, "3m": true, "5m": true, "15m": true, "30m": true,
	"1h": true, "2h": true, "4h": true, "6h": true, "8h": true, "12h": true,
	"1d": true, "3d": true, "1w": true, "1M": true,
}

// TestPeriodMappingsAreBinanceIntervals 断言每个图表周期都映射到 Binance 认可的原生 interval。
func TestPeriodMappingsAreBinanceIntervals(t *testing.T) {
	for period, interval := range Periods {
		if !binanceIntervals[interval] {
			t.Errorf("period %s 映射为 %q，不是 Binance 认可的 interval", period, interval)
		}
	}
}

// TestPeriod240IsFourHours 锁定回归：4 小时必须发 4h，曾经误发 240 导致周线明细与 4 小时图请求全部失败。
func TestPeriod240IsFourHours(t *testing.T) {
	if got := Periods["240"]; got != "4h" {
		t.Fatalf("period 240 必须映射为 4h，实际 %q", got)
	}
}
