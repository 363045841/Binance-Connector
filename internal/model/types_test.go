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

// TestPeriodNamesDeriveFromMapping 确认能力声明与请求翻译表完全同源，防止声明支持但请求漏映射。
func TestPeriodNamesDeriveFromMapping(t *testing.T) {
	if len(PeriodNames) != len(Periods) {
		t.Fatalf("声明周期数 %d 与翻译表键数 %d 不一致", len(PeriodNames), len(Periods))
	}
	seen := make(map[string]bool, len(PeriodNames))
	for _, period := range PeriodNames {
		if seen[period] {
			t.Errorf("能力声明重复周期 %q", period)
		}
		seen[period] = true
		if _, ok := Periods[period]; !ok {
			t.Errorf("能力声明周期 %q 没有对应 Binance interval", period)
		}
	}
	if len(seen) != len(Periods) {
		t.Fatalf("能力声明只覆盖了翻译表的部分周期")
	}
}
