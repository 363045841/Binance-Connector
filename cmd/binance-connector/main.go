// Binance Connector 启动入口，统一处理 HTTP 服务和上游任务的优雅关闭。
package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"binanceconnector/internal/binance"
	"binanceconnector/internal/config"
	"binanceconnector/internal/limit"
	"binanceconnector/internal/model"
	"binanceconnector/internal/server"
)

// main 读取配置并监听，收到中断后先关闭流再等待 HTTP 请求退出。
func main() {
	settings, err := config.Load()
	if err != nil {
		slog.Error("配置无效", "error", err)
		os.Exit(1)
	}
	// 权重窗口与冷却落盘：重启后沿用上次的限流状态，避免频繁起停重新透支上游额度。
	var store limit.Store
	if settings.LimitState != "" {
		store = limit.OpenFileStore(settings.LimitState)
	}
	client := binance.New(settings, store)
	client.StartCatalogRefresh()
	api := server.New(client, settings)
	httpServer := &http.Server{Addr: settings.Address, Handler: api, ReadTimeout: settings.HeaderTimeout, ReadHeaderTimeout: settings.HeaderTimeout, IdleTimeout: settings.IdleTimeout, MaxHeaderBytes: 1 << 20}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	finished := make(chan error, 1)
	go func() {
		slog.Info("Binance Connector 启动", "address", settings.Address, "markets", model.Markets())
		finished <- httpServer.ListenAndServe()
	}()
	select {
	case err := <-finished:
		api.Close()
		if err != http.ErrServerClosed {
			slog.Error("HTTP 服务失败", "error", err)
			os.Exit(1)
		}
		return
	case <-ctx.Done():
	}
	api.Close()
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(shutdown); err != nil {
		slog.Error("HTTP 关闭超时", "error", err)
		_ = httpServer.Close()
	}
}
