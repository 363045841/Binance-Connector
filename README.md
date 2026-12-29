# Binance-Connector

Binance 行情 Connector，为 KlineChartQuant 提供现货与 USDT-M 永续的 K 线、原始逐笔成交、
聚合成交、实时盘口以及历史成交归档，永续额外提供资金费率与未平仓量。目标是让 Footprint
（足迹图）和订单流类功能拿到**真实成交**和**主动买卖方向**，而不是把报价或盘口变化当成成交量。

- 语言：Go 1.24（单 module）
- 默认监听：`127.0.0.1:8091`
- 市场：`spot`（现货）与 `perp`（USDⓈ-M 永续，含加密永续与 TradFi 永续；COIN-M 与季度合约未实现）
- 协议：`/api/v2/market-data`（v2 envelope），另有 `/health`

## 品种标识

```
binance:<market>:<SYMBOL>      例如 binance:spot:BTCUSDT / binance:perp:BTCUSDT
```

`market` 只允许 `spot` 与 `perp`。市场**只能由 ID 前缀决定**，`providerRef.market`
只用于一致性校验，两者不一致直接报错。TradingView 的 `BTCUSDT.P` 对应
`binance:perp:BTCUSDT`——`.P` 只是前端展示习惯，不是本 Connector 的标识格式。

同一 `SYMBOL` 在两个市场是两条独立订阅：`stream.Key` 带 `market` 维度，
权重预算也按市场隔离（现货冷却不影响永续）。

## 快速开始

```bash
# 依赖（gorilla/websocket）
go mod download

# 运行（默认监听 127.0.0.1:8091）
go run ./cmd/binance-connector

# 构建
go build -o bin/binance-connector.exe ./cmd/binance-connector

# 测试（不依赖外网）
go test -race ./...

# 真实 Binance 连通性验证（网络可直连或已按控制面配置代理）
$env:BINANCE_LIVE_TEST='1'; go test ./internal/binance -run '^TestLive' -v
```

## 配置

全部通过环境变量读取，业务代码不直接访问 `os.environ`。

| 变量 | 默认 | 说明 |
|---|---|---|
| `BINANCE_LISTEN` | `127.0.0.1:8091` | HTTP 监听地址 |
| `BINANCE_REST_URL` | `https://data-api.binance.vision` | 现货公共行情 REST（免 Key） |
| `BINANCE_HISTORY_URL` | `https://api.binance.com` | 现货 `historicalTrades` 专用域名 |
| `BINANCE_WS_URL` | `wss://data-stream.binance.vision` | 现货公共行情 WebSocket |
| `BINANCE_ARCHIVE_URL` | `https://data.binance.vision` | 现货历史成交归档 |
| `BINANCE_PERP_REST_URL` | `https://fapi.binance.com` | 永续 REST（公开端点免 Key） |
| `BINANCE_PERP_HISTORY_URL` | `https://fapi.binance.com` | 永续历史成交宿主（同域） |
| `BINANCE_PERP_WS_URL` | `wss://fstream.binance.com` | 永续 WebSocket |
| `BINANCE_PERP_ARCHIVE_URL` | `https://data.binance.vision` | 永续历史成交归档 |
| `BINANCE_CACHE_DIR` | `data/archives` | 归档缓存目录 |
| `BINANCE_API_KEY` | 空 | 仅现货 `historicalTrades` 可能用到 |
| `BINANCE_ALLOWED_ORIGINS` | 空 | loopback 之外额外放行的浏览器来源，逗号分隔（如 `https://363045841.github.io`） |
| `BINANCE_INTERACTIVE_TIMEOUT` | `10s` | 交互请求预算（K 线、成交页、盘口、探针） |
| `BINANCE_RANGE_TIMEOUT` | `90s` | 范围请求预算（`trades/range`、`footprint/range`） |
| `BINANCE_ARCHIVE_TIMEOUT` | `5m` | 归档请求预算（下载与读取） |
| `BINANCE_CONNECT_TIMEOUT` | `3s` | 拨号、TLS 与 WS 握手守卫 |
| `BINANCE_HEADER_TIMEOUT` | `5s` | 上游响应头守卫；同时作为本地请求读取超时 |
| `BINANCE_SYNC_TIMEOUT` | `10s` | 盘口首个增量的同步上限 |
| `BINANCE_WS_READ_TIMEOUT` | `90s` | 上游 WS 读空闲上限 |
| `BINANCE_SSE_WRITE_TIMEOUT` | `15s` | SSE 单次写截止时间 |
| `BINANCE_IDLE_TIMEOUT` | `60s` | HTTP keep-alive 空闲上限 |
| `BINANCE_KEEPALIVE` | `15s` | SSE keepalive 间隔 |
| `BINANCE_STREAM_BUFFER` | `512` | 每条流的缓冲事件数 |
| `BINANCE_REPLAY_SIZE` | `2048` | SSE/订阅回放窗口 |
| `BINANCE_MAX_STREAMS` | `64` | 并发上游订阅上限 |
| `BINANCE_DEPTH_SNAPSHOT_LIMIT` | `1000` | 盘口快照默认档位 |
| `BINANCE_IDLE_GRACE` | `30s` | 空订阅回收等待 |
| `BINANCE_RECONNECT_MIN` | `1s` | WS 重连最小退避 |
| `BINANCE_RECONNECT_MAX` | `30s` | WS 重连最大退避 |
| `BINANCE_WEIGHT_PER_MINUTE` | `1200` | 现货出口请求权重预算 |
| `BINANCE_PERP_WEIGHT_PER_MINUTE` | `2400` | 永续出口请求权重预算（交易所按市场分 IP 计权重） |
| `BINANCE_LIMIT_STATE` | `<BINANCE_CACHE_DIR 的上级>/rate-limit.json` | 权重窗口与 429 冷却的持久化文件；空串表示只保存在内存 |
| `BINANCE_CATCHUP_PAGES` | `20` | 断线回补最大分页 |
| `BINANCE_MAX_BOOK_LEVELS` | `50000` | 已知盘口档位上限 |

**代理说明**：出站网络配置由 Connector 自己持有，持久化在数据根目录的 `network.json`
（缺省为 `direct` 直连；`environment` 读取标准 `HTTP_PROXY` / `HTTPS_PROXY` / `NO_PROXY`）。可通过前端数据源面板
或控制接口配置：`GET/PUT /api/v2/connector/network`、`POST /api/v2/connector/network/test`
（仅 loopback 可访问）；不再读取 `BINANCE_PROXY`，也不内置任何代理地址或端口。

## 预算与重试

一次用户请求只有一个时钟：入口按档位（交互 / 范围 / 归档）发放预算，下游所有调用与重试都从同一份预算里扣。调用方可以用 `X-Request-Timeout-Ms` 声明更小的预算，只能缩小、不能放大。

重试只发生在「连接器 → Binance」这一跳，且只针对连接建立或复用失败：最多一次、全抖动，并同时受请求预算与进程级重试令牌桶约束（约 20%，低流量最低 5 次）。超时、4xx、5xx 不重试；429 走 `Retry-After` 冷却。

失败信封里的 `retryable` 表示「调用方是否可以重试这一跳」，不是「上游刚才抖了一下」。连接器已经重试过的失败一律为 `false`，避免调用方再重试造成乘数。

SSE 流不设总预算：它的生命周期由连接本身决定；断线重连由客户端按退避策略负责，不属于请求重试。

## 接口

| 方法 | 路径 | 用途 |
|---|---|---|
| GET | `/health` | 健康检查（返回 `sourceId` 与 `markets`） |
| GET | `/api/v2/market-data/sources/binance/probe` | 上游探测与能力清单（`?market=`） |
| POST | `/api/v2/market-data/instruments/search` | 品种搜索（`market` 缺省合并全部市场） |
| POST | `/api/v2/market-data/bars` | 历史 K 线（UTC、exclusive 游标） |
| POST | `/api/v2/market-data/trades` | 成交分页（`raw` / `aggregated`） |
| POST | `/api/v2/market-data/trades/range` | 聚合成交时间范围（左闭右开，完整覆盖） |
| POST | `/api/v2/market-data/footprint/range` | 按 bar 与价格档位聚合的足迹（前端不搬逐笔成交） |
| GET | `/api/v2/market-data/sources/binance/depth` | 盘口 REST 基线（`?market=&symbol=`） |
| GET | `/api/v2/market-data/sources/binance/stream` | 实时 K 线 SSE（`?instruments=`） |
| GET | `/api/v2/market-data/sources/binance/quotes` | 报价 SSE（`?instruments=`） |
| GET | `/api/v2/market-data/sources/binance/trades/stream` | 实时成交 SSE（`?market=&symbol=&kind=`） |
| GET | `/api/v2/market-data/sources/binance/depth/stream` | 实时盘口 SSE（`?market=&symbol=`） |
| GET | `/api/v2/market-data/sources/binance/trades/archive` | 历史成交 NDJSON（`?market=&symbol=&date=`） |
| GET | `/api/v2/market-data/sources/binance/funding` | 永续资金费率（仅 `market=perp`） |
| GET | `/api/v2/market-data/sources/binance/open-interest` | 永续未平仓量（仅 `market=perp`） |

`market` 缺省为「全部市场」：搜索结果合并 `spot` 与 `perp`，同一代码返回两条独立身份
（`binance:spot:BTCUSDT` 与 `binance:perp:BTCUSDT`），这样不加后缀也能搜到永续；
显式声明 `market` 时只搜该市场。`instrumentTypes` 按目录里的真实类别
（`crypto` / `stock` / `future` / `forex`）过滤，请求本源没有的类别返回空数组。
`/funding` 与 `/open-interest` 在现货上返回 `UNSUPPORTED_CAPABILITY`，不返回空数组。

成功返回 `{"data":...,"requestId":...}`，失败返回 `{"error":{"code","message","retryable","retryAfterMs"?},"requestId"}`；`Retry-After` 响应头只在 429 时出现。

## 关键语义

- **成交方向**：`isBuyerMaker=true` → 主动卖（bid volume）；`false` → 主动买（ask volume）。
  缺少该标记时直接报错，不猜测方向。
- **精度**：价格、数量以**十进制字符串**返回（`price`/`size`/`quoteSize`），避免前端浮点丢精度。
- **raw vs aggregated**：两者 ID 空间不同（`tradeId` vs `aggTradeId`），互不混用；
  Footprint 统一使用 `aggregated`（同日同价的成交已合并，按价位买/卖量与原始逐笔等价）。
- **成交量单位**：`baseAsset`（基础资产数量，非成交额）。
- **盘口**：绝对数量增量，`0` 表示删除；序号断档即重新获取基线，绝不累加或跳过。
- **归档时间**：现货 2025-01-01 起为微秒、之前毫秒，八列无表头；永续七列带表头、
  始终毫秒。适配层统一到毫秒，并保留 `timestampMicros`；列数与单位由市场布局声明，不按日期猜。
- **WS 路由**：2026-04-23 起永续按流类型拆分前缀——盘口与 `@trade` 走 `/public/ws/`，
  聚合成交与 K 线走 `/market/ws/`；旧 `/ws/` 已下线，混放会握手成功但收不到帧。
- **SSE 回放**：`id` 为 `<epoch>:<seq>`；窗口内可回放，窗口外返回 `REPLAY_GAP` 并附当前快照。
- **慢消费者**：缓冲区满即断开（需回放），不静默丢帧。

## 目录结构

```
cmd/binance-connector/   — 启动入口
internal/network/        — 出站网络配置、代理解析与本地控制面
internal/protocol/       — 本地错误码目录与主仓生成契约的类型别名
internal/budget/         — 请求预算与进程级重试令牌桶
internal/model/          — v2 契约（Bar/Trade/Level/Frame/Instrument）
internal/binance/        — REST、WebSocket、盘口、归档、限流
internal/stream/         — 共享订阅 Hub（回放、背压、空闲回收）
internal/server/         — HTTP/SSE/NDJSON 路由与 envelope
```

## 已知限制

- **COIN-M 与季度合约**：只实现 USDⓈ-M 永续，其中加密永续（`PERPETUAL`）与 TradFi 永续
  （`TRADIFI_PERPETUAL`：股票、商品、外汇、Pre-IPO）都进目录。TradFi 永续实测 24×7 连续成交，
  复用 `BINANCE_PERP` 会话；`underlyingType` 未登记的组合不进目录，不猜类别。
- **永续原始成交深历史**：`/fapi/v1/trades` 忽略 `fromId`，`/fapi/v1/historicalTrades`
  需签名，故 `raw` 不支持按 ID 回补；如需深历史请用 `aggregated` 或归档。
- **按 ID 深历史（现货）**：`historicalTrades` 依赖 `api.binance.com`，本网络需代理；无代理时
  深度回补以归档为主。
- **多交易所**：Bybit / OKX 未实现。
- **鉴权与部署**：仅允许本机浏览器来源；远程部署需自行配置反向代理与 CORS。

实现范围见 KlineChartQuant Issue #296。


## Footprint 数据

前端选择足迹图后调用 `POST /api/v2/market-data/footprint/range`，请求携带图表按 bar 边界
切好的 `ranges` 与价格档位宽度 `rowSize`。Connector 扫描一次成交，按「bar × 价格档位 ×
主动方向」累计成交量与成交额，返回每个档位的 `bid/ask` 与 `bidTurnover/askTurnover`；
前端不再接收逐笔成交。

当前 bar 由图表以固定间隔对同一端点发起部分区间刷新；收盘 bar 才由历史请求补齐。单次
最多 512 根 bar、跨度 7 天、扫描 50 万笔，超限返回 422。
