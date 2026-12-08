// 足迹聚合单测：档位取整、买卖方向、成交量/成交额双口径与区间校验都在纯函数层验证。
package binance

import (
	"context"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"binanceconnector/internal/model"
)

// TestFootprintBuckets 验证同一档位按方向累计、档位升序，且成交量与成交额同时输出。
func TestFootprintBuckets(t *testing.T) {
	rowSize := big.NewRat(1, 1)
	frame := map[string]*footprintTotals{
		"100": newFootprintTotals(),
		"99":  newFootprintTotals(),
	}
	frame["100"].bid.Add(frame["100"].bid, big.NewRat(4, 1))
	frame["100"].ask.Add(frame["100"].ask, big.NewRat(2, 1))
	frame["100"].bidTurnover.Add(frame["100"].bidTurnover, big.NewRat(402, 1))
	frame["100"].askTurnover.Add(frame["100"].askTurnover, big.NewRat(200, 1))
	frame["99"].ask.Add(frame["99"].ask, big.NewRat(3, 2))

	bar := buildFootprintBar(model.FootprintRange{From: 1000, To: 2000}, frame, rowSize, 2)
	if bar.Timestamp != 1000 || bar.From != 1000 || bar.To != 2000 {
		t.Fatalf("bar 头错误: %+v", bar)
	}
	if len(bar.Cells) != 2 || bar.Cells[0].Price != "99" || bar.Cells[1].Price != "100" {
		t.Fatalf("档位未按价格升序: %+v", bar.Cells)
	}
	if bar.Cells[1].Bid != "4" || bar.Cells[1].Ask != "2" {
		t.Fatalf("档位方向累计错误: %+v", bar.Cells[1])
	}
	if bar.Cells[1].BidTurnover != "402" || bar.Cells[1].AskTurnover != "200" {
		t.Fatalf("成交额累计错误: %+v", bar.Cells[1])
	}
	if bar.Cells[0].BidTurnover != "0" || bar.Cells[0].AskTurnover != "0" {
		t.Fatal("空方向必须输出 0，而不是省略字段")
	}
}

// TestFootprintTier 验证 floor 取整落在档位下沿。
func TestFootprintTier(t *testing.T) {
	row := big.NewRat(1, 1)
	for _, tc := range []struct {
		price, want string
	}{
		{"100.00", "100"},
		{"100.99", "100"},
		{"101.00", "101"},
		{"0.10", "0"},
		{"25999.99", "25999"},
	} {
		price, ok := new(big.Rat).SetString(tc.price)
		if !ok {
			t.Fatalf("测试价格非法: %s", tc.price)
		}
		if got := footprintTier(price, row).String(); got != tc.want {
			t.Fatalf("tier(%s) = %s，期望 %s", tc.price, got, tc.want)
		}
	}
}

// TestFootprintRangeValidation 验证乱序、重叠、未来区间和超长跨度都被拒绝。
func TestFootprintRangeValidation(t *testing.T) {
	now := time.Now().UnixMilli()
	for _, tc := range []struct {
		name   string
		ranges []model.FootprintRange
	}{
		{"空", nil},
		{"起点非正", []model.FootprintRange{{From: 0, To: now}}},
		{"空区间", []model.FootprintRange{{From: now - 10, To: now - 10}}},
		{"未来", []model.FootprintRange{{From: now, To: now + 60_000}}},
		{"乱序", []model.FootprintRange{{From: now - 60_000, To: now - 30_000}, {From: now - 90_000, To: now - 60_000}}},
		{"重叠", []model.FootprintRange{{From: now - 60_000, To: now - 30_000}, {From: now - 40_000, To: now}}},
		{"跨度过长", []model.FootprintRange{{From: now - 8*24*60*60_000, To: now}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := validateFootprintRanges(tc.ranges); err == nil {
				t.Fatal("非法区间必须被拒绝")
			}
		})
	}
}

// TestFootprintScan 用假 REST 端点验证扫描、分区、方向与格式化整条路径。
func TestFootprintScan(t *testing.T) {
	barStart := time.Now().UTC().Truncate(time.Minute).Add(-2 * time.Minute).UnixMilli()
	ranges := []model.FootprintRange{
		{From: barStart, To: barStart + 60_000},
		{From: barStart + 60_000, To: barStart + 120_000},
	}
	trades := []struct {
		id    int64
		price string
		size  string
		ts    int64
		buyer bool
	}{
		{1, "100.00", "2", barStart + 10, false},
		{2, "100.50", "1", barStart + 20, true},
		{3, "100.50", "3", barStart + 30, true},
		{4, "99.00", "1.5", barStart + 60_010, false},
	}
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v3/aggTrades" {
			t.Errorf("意外路径: %s", r.URL.Path)
			w.WriteHeader(404)
			return
		}
		limit := r.URL.Query().Get("limit")
		fromID, _ := strconv.ParseInt(r.URL.Query().Get("fromId"), 10, 64)
		selected := make([]int, 0, len(trades))
		for index, item := range trades {
			if item.id < fromID {
				continue
			}
			selected = append(selected, index)
			if limit == "1" {
				break
			}
		}
		sort.Ints(selected)
		payload := make([]string, 0, len(selected))
		for _, index := range selected {
			item := trades[index]
			payload = append(payload, fmt.Sprintf(`{"a":%d,"p":%q,"q":%q,"f":%d,"l":%d,"T":%d,"m":%t}`, item.id, item.price, item.size, item.id, item.id, item.ts, item.buyer))
		}
		_, _ = w.Write([]byte("[" + strings.Join(payload, ",") + "]"))
	}))
	defer up.Close()

	settings := withREST(settingsForTest(t), model.MarketSpot, up.URL)
	client := New(settings, nil)
	defer client.Close()

	series, err := client.Footprint(context.Background(), model.MarketSpot, "BTCUSDT", ranges, "1.00")
	if err != nil {
		t.Fatal(err)
	}
	if series.RowSize != "1" || series.Applied.From != ranges[0].From || series.Applied.To != ranges[1].To {
		t.Fatalf("结果头错误: %+v", series)
	}
	if len(series.Bars) != 2 {
		t.Fatalf("bar 数量 = %d", len(series.Bars))
	}
	first := series.Bars[0]
	if len(first.Cells) != 1 || first.Cells[0].Price != "100" || first.Cells[0].Bid != "4" || first.Cells[0].Ask != "2" {
		t.Fatalf("第一根聚合错误: %+v", first)
	}
	if first.Cells[0].BidTurnover != "402" || first.Cells[0].AskTurnover != "200" {
		t.Fatalf("第一根成交额错误: %+v", first.Cells[0])
	}
	second := series.Bars[1]
	if len(second.Cells) != 1 || second.Cells[0].Price != "99" || second.Cells[0].Bid != "0" || second.Cells[0].Ask != "1.5" {
		t.Fatalf("第二根聚合错误: %+v", second)
	}
}
