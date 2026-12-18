// catalog.go 维护按市场隔离的品种目录快照，并在后台独立预算下拉取与刷新。

package binance

import (
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"sync"
	"time"

	"binanceconnector/internal/budget"
	"binanceconnector/internal/config"
	"binanceconnector/internal/model"
	"binanceconnector/internal/protocol"
)

const (
	// catalogRefreshTTL 是目录快照的新鲜期；到期后由请求后台刷新并继续返回旧快照。
	catalogRefreshTTL = time.Hour
	// catalogRetryDelay 是刷新失败后的退避，避免每个搜索请求都重试上游。
	catalogRetryDelay = 30 * time.Second
	// catalogRefreshBudget 是后台目录下载的独立预算，不占用用户请求预算。
	catalogRefreshBudget = 60 * time.Second
)

// catalogState 是单个市场的目录状态：已解析快照、刷新中通道与最近失败。
type catalogState struct {
	mu          sync.Mutex
	instruments []model.Instrument
	loadedAt    time.Time
	nextRefresh time.Time
	loading     chan struct{}
	lastErr     error
}

// StartCatalogRefresh 在启动时并发预热全部市场的目录快照。
//
// 只触发一次；刷新使用独立预算与客户端生命周期 context，请求路径只读快照。
func (c *Client) StartCatalogRefresh() {
	c.catalogOnce.Do(func() {
		for _, market := range model.Markets() {
			state, err := c.catalogState(market)
			if err != nil {
				slog.Error("品种目录初始化失败", "market", market, "error", err)
				continue
			}
			now := c.now()
			state.mu.Lock()
			if state.instruments == nil && state.loading == nil &&
				(state.nextRefresh.IsZero() || !now.Before(state.nextRefresh)) {
				c.startCatalogRefreshLocked(market, state)
			}
			state.mu.Unlock()
		}
	})
}

// catalogState 返回市场对应的目录状态；未知市场是调用方错误。
func (c *Client) catalogState(market string) (*catalogState, error) {
	if _, ok := marketEndpoints(market); !ok {
		return nil, fmt.Errorf("不支持的市场: %s", market)
	}
	state, ok := c.catalogs[market]
	if !ok {
		return nil, protocol.Newf(protocol.InvalidRequest, "缺少市场目录缓存: %s", market)
	}
	return state, nil
}

// startCatalogRefreshLocked 在持有 state.mu 时启动后台刷新；已有刷新则复用同一通道。
func (c *Client) startCatalogRefreshLocked(market string, state *catalogState) chan struct{} {
	if state.loading != nil {
		return state.loading
	}
	done := make(chan struct{})
	state.loading = done
	state.lastErr = nil
	go func() {
		ctx, _, cancel := budget.Start(c.rootCtx, catalogRefreshBudget)
		items, err := c.fetchCatalog(ctx, market)
		cancel()

		now := c.now()
		state.mu.Lock()
		if err == nil {
			state.instruments = items
			state.loadedAt = now
			state.nextRefresh = now.Add(c.catalogTTL)
			state.lastErr = nil
		} else {
			state.lastErr = err
			state.nextRefresh = now.Add(catalogRetryDelay)
			slog.Warn("品种目录刷新失败", "market", market, "error", err)
		}
		state.loading = nil
		close(done)
		state.mu.Unlock()
	}()
	return done
}

// fetchCatalog 用后台预算下载并解析一个市场的完整目录。
func (c *Client) fetchCatalog(ctx context.Context, market string) ([]model.Instrument, error) {
	spec, ok := marketEndpoints(market)
	if !ok {
		return nil, fmt.Errorf("不支持的市场: %s", market)
	}
	query := url.Values{}
	if market == model.MarketSpot {
		query.Set("showPermissionSets", "false")
	}
	var raw struct {
		Symbols []exchangeEntry
	}
	if err := c.get(ctx, market, config.EndpointREST, spec.exchangeInfo, query, spec.exchangeCost, false, &raw); err != nil {
		return nil, err
	}
	return buildCatalog(market, raw.Symbols)
}

// cloneInstruments 复制目录切片与可变引用，调用方无法改写缓存快照。
func cloneInstruments(source []model.Instrument) []model.Instrument {
	out := make([]model.Instrument, len(source))
	copy(out, source)
	for i := range out {
		if out[i].ProviderRef == nil {
			continue
		}
		ref := make(map[string]string, len(out[i].ProviderRef))
		for key, value := range out[i].ProviderRef {
			ref[key] = value
		}
		out[i].ProviderRef = ref
	}
	return out
}

// Instruments 返回市场品种目录的不可变快照。
//
// 已有快照时立即返回并仅在到期后触发后台刷新；首次加载等待后台刷新结果，
// 但刷新生命周期不绑定请求 context，请求取消不会中止目录下载。
func (c *Client) Instruments(ctx context.Context, market string) ([]model.Instrument, error) {
	state, err := c.catalogState(market)
	if err != nil {
		return nil, err
	}
	now := c.now()
	state.mu.Lock()
	if state.instruments != nil {
		snapshot := cloneInstruments(state.instruments)
		if !now.Before(state.nextRefresh) && state.loading == nil {
			c.startCatalogRefreshLocked(market, state)
		}
		state.mu.Unlock()
		return snapshot, nil
	}
	var wait chan struct{}
	if state.loading == nil {
		if !state.nextRefresh.IsZero() && now.Before(state.nextRefresh) {
			lastErr := state.lastErr
			state.mu.Unlock()
			if lastErr != nil {
				return nil, lastErr
			}
			return nil, protocol.New(protocol.UpstreamUnavailable, "品种目录暂不可用")
		}
		wait = c.startCatalogRefreshLocked(market, state)
	} else {
		wait = state.loading
	}
	state.mu.Unlock()

	select {
	case <-wait:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	state.mu.Lock()
	items := state.instruments
	lastErr := state.lastErr
	state.mu.Unlock()
	if items != nil {
		return cloneInstruments(items), nil
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, protocol.New(protocol.UpstreamUnavailable, "品种目录暂不可用")
}
