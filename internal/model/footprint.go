// 足迹价格档位契约：按 bar 区间聚合的买卖成交量，前端不再接收逐笔成交。
package model

// FootprintRange 是一根 bar 的左闭右开时间区间；区间由图表按自己的 bar 边界给出。
type FootprintRange struct {
	From int64 `json:"from"`
	To   int64 `json:"to"`
}

// FootprintCell 是一个价格档位的聚合结果。Bid/Ask 是主动卖/主动买成交量，
// Turnover 是对应的成交额；两者同时返回，切换展示口径不需要重新请求。
type FootprintCell struct {
	Tier        string `json:"tier"`
	Price       string `json:"price"`
	Bid         string `json:"bid"`
	Ask         string `json:"ask"`
	BidTurnover string `json:"bidTurnover"`
	AskTurnover string `json:"askTurnover"`
}

// FootprintBar 是一根 bar 的足迹聚合；Cells 按价格档位升序。
type FootprintBar struct {
	Timestamp int64           `json:"timestamp"`
	From      int64           `json:"from"`
	To        int64           `json:"to"`
	Cells     []FootprintCell `json:"cells"`
}

// FootprintSeries 是一次区间查询的结果；RowSize 是档位宽度，保证前端格式化与后端一致。
type FootprintSeries struct {
	RowSize    string         `json:"rowSize"`
	VolumeUnit string         `json:"volumeUnit"`
	Applied    FootprintRange `json:"applied"`
	Bars       []FootprintBar `json:"bars"`
}
