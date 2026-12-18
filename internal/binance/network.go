package binance

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"binanceconnector/internal/budget"
	"binanceconnector/internal/model"
	"binanceconnector/internal/network"
	"binanceconnector/internal/protocol"
)

// TestNetwork 用候选配置走真实出站链路访问 Binance 只读时间端点，
// 并按 proxy-connect / proxy-handshake / upstream 三阶段报告失败原因。
func (c *Client) TestNetwork(
	ctx context.Context,
	cfg network.Config,
) protocol.ConnectorNetworkTestResult {
	started := time.Now()
	ctx, _, cancel := budget.Start(ctx, 10*time.Second)
	defer cancel()
	base := strings.TrimRight(c.Settings.Markets[model.MarketSpot].REST, "/")
	target, err := url.Parse(base + "/api/v3/time")
	if err != nil {
		return protocol.ConnectorNetworkTestFailure{
			Status:  protocol.ConnectorNetworkTestFailureStatusFailed,
			Stage:   protocol.ConnectorNetworkTestStageUpstream,
			Message: fmt.Sprintf("上游地址无效: %v", err),
		}
	}
	resolver := network.NewResolver(cfg, c.Settings.Network.Env())
	proxyURL, err := resolver.ProxyForURL(target)
	if err != nil {
		return protocol.ConnectorNetworkTestFailure{
			Status:  protocol.ConnectorNetworkTestFailureStatusFailed,
			Stage:   protocol.ConnectorNetworkTestStageProxyConnect,
			Message: err.Error(),
		}
	}
	if proxyURL != nil {
		conn, dialErr := net.DialTimeout("tcp", proxyURL.Host, 5*time.Second)
		if dialErr != nil {
			return protocol.ConnectorNetworkTestFailure{
				Status:  protocol.ConnectorNetworkTestFailureStatusFailed,
				Stage:   protocol.ConnectorNetworkTestStageProxyConnect,
				Message: fmt.Sprintf("代理不可用 %s: %v", proxyURL.Host, dialErr),
			}
		}
		_ = conn.Close()
	}
	client := &http.Client{
		Timeout: 8 * time.Second,
		Transport: &http.Transport{
			Proxy:                 resolver.ProxyFunc(),
			TLSHandshakeTimeout:   5 * time.Second,
			ResponseHeaderTimeout: 5 * time.Second,
			DisableKeepAlives:     true,
		},
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return protocol.ConnectorNetworkTestFailure{
			Status:  protocol.ConnectorNetworkTestFailureStatusFailed,
			Stage:   protocol.ConnectorNetworkTestStageUpstream,
			Message: err.Error(),
		}
	}
	response, err := client.Do(request)
	if err != nil {
		stage := protocol.ConnectorNetworkTestStageUpstream
		if proxyURL != nil {
			lower := strings.ToLower(err.Error())
			if strings.Contains(lower, "proxyconnect") || strings.Contains(lower, "socks") || strings.Contains(lower, "proxy") {
				stage = protocol.ConnectorNetworkTestStageProxyHandshake
			}
		}
		message := err.Error()
		if strings.TrimSpace(message) == "" {
			message = "上游请求失败"
		}
		return protocol.ConnectorNetworkTestFailure{
			Status:  protocol.ConnectorNetworkTestFailureStatusFailed,
			Stage:   stage,
			Message: message,
		}
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 1024))
	_ = response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return protocol.ConnectorNetworkTestFailure{
			Status:  protocol.ConnectorNetworkTestFailureStatusFailed,
			Stage:   protocol.ConnectorNetworkTestStageUpstream,
			Message: fmt.Sprintf("上游返回 HTTP %d", response.StatusCode),
		}
	}
	return protocol.ConnectorNetworkTestSuccess{
		Status:    protocol.ConnectorNetworkTestSuccessStatusOk,
		LatencyMs: int(time.Since(started).Milliseconds()),
	}
}
