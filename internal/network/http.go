package network

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"

	"binanceconnector/internal/protocol"
)

const (
	apiPath     = "/api/v2/connector/network"
	testAPIPath = "/api/v2/connector/network/test"
	bodyLimit   = 64 << 10
)

// Manager 持有配置目录与运行期解析器，是单个 Connector 网络配置的唯一所有者。
type Manager struct {
	rootDir  string
	resolver *Resolver
}

// OpenManager 从数据目录加载配置并创建管理器；network.json 缺失时使用显式缺省配置。
func OpenManager(rootDir string, env Env) (*Manager, error) {
	cfg, err := ReadConfig(rootDir)
	if err != nil {
		return nil, err
	}
	return &Manager{rootDir: rootDir, resolver: NewResolver(cfg, env)}, nil
}

// newManager 用给定配置创建管理器，主要用于进程内测试。
func newManager(rootDir string, cfg Config, env Env) *Manager {
	return &Manager{rootDir: rootDir, resolver: NewResolver(cfg, env)}
}

// Env 返回创建解析器时注入的环境变量来源。
func (m *Manager) Env() Env { return m.resolver.Env() }

// Resolver 返回供出站传输读取的解析器。
func (m *Manager) Resolver() *Resolver { return m.resolver }

// Config 返回当前生效配置。
func (m *Manager) Config() Config { return m.resolver.Config() }

// Update 校验并持久化配置，成功后再热替换运行期快照。
func (m *Manager) Update(cfg Config) (Config, error) {
	saved, err := WriteConfig(m.rootDir, cfg)
	if err != nil {
		return Config{}, err
	}
	m.resolver.Update(saved)
	return saved, nil
}

// TestFunc 用候选配置测试 Connector 实际依赖的只读上游连通性。
type TestFunc func(ctx context.Context, cfg Config) protocol.ConnectorNetworkTestResult

// Handler 是 `/api/v2/connector/network` 控制面的本地 HTTP 处理器。
type Handler struct {
	manager *Manager
	test    TestFunc
}

// NewHandler 创建控制面处理器。
func NewHandler(manager *Manager, test TestFunc) *Handler {
	return &Handler{manager: manager, test: test}
}

// isLoopbackRemote 判断请求来源地址是否为本机回环。
func isLoopbackRemote(remoteAddr string) bool {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		host = remoteAddr
	}
	ip := net.ParseIP(strings.Trim(host, "[]"))
	return ip != nil && ip.IsLoopback()
}

// isLoopbackHostHeader 仅接受本机主机名/IP 的 Host 头，防 DNS rebinding。
func isLoopbackHostHeader(hostHeader string) bool {
	if hostHeader == "" {
		return false
	}
	host := hostHeader
	if strings.HasPrefix(host, "[") {
		if end := strings.Index(host, "]"); end >= 0 {
			host = host[1:end]
		}
	} else if idx := strings.LastIndex(host, ":"); idx >= 0 && !strings.Contains(host[:idx], ":") {
		host = host[:idx]
	}
	host = strings.ToLower(host)
	return host == "localhost" || host == "127.0.0.1" || host == "::1"
}

// isLoopbackOrigin 允许无 Origin 或本机 Web 来源；公开站点来源全部拒绝。
func isLoopbackOrigin(origin string) bool {
	if origin == "" {
		return true
	}
	parsed, err := url.Parse(origin)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return false
	}
	host := strings.ToLower(parsed.Hostname())
	return host == "localhost" || host == "127.0.0.1" || host == "::1"
}

// writeControlHeaders 对允许的本机 Origin 回显 CORS，不使用通配符。
func writeControlHeaders(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if origin := r.Header.Get("Origin"); origin != "" && isLoopbackOrigin(origin) {
		w.Header().Set("Access-Control-Allow-Origin", origin)
		w.Header().Add("Vary", "Origin")
	}
}

// ServeHTTP 处理控制面请求；所有校验失败都返回协议错误 envelope。
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !isLoopbackRemote(r.RemoteAddr) || !isLoopbackHostHeader(r.Host) {
		protocol.WriteError(w, protocol.New(protocol.AccessDenied, "控制接口只允许本机访问"))
		return
	}
	if !isLoopbackOrigin(r.Header.Get("Origin")) {
		protocol.WriteError(w, protocol.New(protocol.AccessDenied, "来源未允许访问控制接口"))
		return
	}
	writeControlHeaders(w, r)
	if r.Method == http.MethodOptions {
		w.Header().Set("Access-Control-Allow-Methods", "GET, PUT, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		w.WriteHeader(http.StatusNoContent)
		return
	}
	switch r.URL.Path {
	case apiPath:
		h.serveConfig(w, r)
	case testAPIPath:
		h.serveTest(w, r)
	default:
		protocol.WriteError(w, protocol.New(protocol.NotFound, "未知控制面路径"))
	}
}

// serveConfig 处理配置读取与全量替换。
func (h *Handler) serveConfig(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		protocol.WriteSuccess(w, h.manager.Config())
	case http.MethodPut:
		raw, err := io.ReadAll(io.LimitReader(r.Body, bodyLimit+1))
		if err != nil {
			protocol.WriteError(w, protocol.New(protocol.InvalidRequest, "读取请求体失败"))
			return
		}
		if len(raw) > bodyLimit {
			protocol.WriteError(w, protocol.New(protocol.InvalidRequest, "请求体过大"))
			return
		}
		cfg, err := ParseConfig(raw)
		if err != nil {
			protocol.WriteError(w, protocol.New(protocol.InvalidRequest, err.Error()))
			return
		}
		if _, err := h.manager.Update(cfg); err != nil {
			protocol.WriteError(w, protocol.New(protocol.Internal, err.Error()))
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		protocol.WriteError(w, protocol.New(protocol.InvalidRequest, "仅支持 GET / PUT"))
	}
}

// serveTest 用候选配置测试上游连通性，不修改已保存配置。
func (h *Handler) serveTest(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		protocol.WriteError(w, protocol.New(protocol.InvalidRequest, "仅支持 POST"))
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, bodyLimit+1))
	if err != nil {
		protocol.WriteError(w, protocol.New(protocol.InvalidRequest, "读取请求体失败"))
		return
	}
	if len(raw) > bodyLimit {
		protocol.WriteError(w, protocol.New(protocol.InvalidRequest, "请求体过大"))
		return
	}
	cfg, err := ParseConfig(raw)
	if err != nil {
		protocol.WriteError(w, protocol.New(protocol.InvalidRequest, err.Error()))
		return
	}
	protocol.WriteSuccess(w, h.test(r.Context(), cfg))
}
