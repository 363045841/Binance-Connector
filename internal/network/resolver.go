package network

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
)

// Env 是环境变量读取函数；由 config 包注入，避免网络包直接访问 os.Getenv。
type Env func(string) string

// Resolver 持有当前生效配置快照，供 HTTP 与 WebSocket 出站按目标解析代理。
type Resolver struct {
	value atomic.Value // Config
	env   Env
}

// NewResolver 创建绑定初始配置与环境变量来源的解析器。
func NewResolver(cfg Config, env Env) *Resolver {
	r := &Resolver{env: env}
	r.value.Store(cfg)
	return r
}

// Env 返回环境变量读取函数，供候选配置测试复用同一来源。
func (r *Resolver) Env() Env { return r.env }

// Config 返回当前配置快照。
func (r *Resolver) Config() Config { return r.value.Load().(Config) }

// Update 原子替换配置快照；已在途连接不受影响，后续请求生效。
func (r *Resolver) Update(cfg Config) { r.value.Store(cfg) }

// ProxyFunc 返回 net/http Transport 与 WebSocket Dialer 共用的代理选择函数。
func (r *Resolver) ProxyFunc() func(*http.Request) (*url.URL, error) {
	return func(req *http.Request) (*url.URL, error) {
		return r.ProxyForURL(req.URL)
	}
}

// proxyURLFromEndpoint 把结构化代理端点转换为 net/http 认识的 URL。
func proxyURLFromEndpoint(endpoint manualEndpoint) (*url.URL, error) {
	hostPort := net.JoinHostPort(endpoint.host, strconv.Itoa(endpoint.port))
	return &url.URL{Scheme: endpoint.scheme, Host: hostPort}, nil
}

type manualEndpoint struct {
	scheme string
	host   string
	port   int
}

// ProxyForURL 为一次目标 URL 解析生效代理；nil 表示直连。
func (r *Resolver) ProxyForURL(target *url.URL) (*url.URL, error) {
	cfg := r.Config()
	switch cfg.mode {
	case modeDirect:
		return nil, nil
	case modeManual:
		proxy, _ := cfg.ManualProxy()
		return proxyURLFromEndpoint(manualEndpoint{
			scheme: string(proxy.Scheme),
			host:   proxy.Host,
			port:   proxy.Port,
		})
	case modeEnvironment:
		return environmentProxy(target, r.env)
	default:
		return nil, fmt.Errorf("无效网络配置模式: %q", cfg.mode)
	}
}

// isLoopbackHost 判断目标是否为本机回环；environment 模式下回环永远直连。
func isLoopbackHost(hostname string) bool {
	host := strings.ToLower(strings.Trim(hostname, "[]"))
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// bypassesProxy 按 NO_PROXY 语义匹配主机：支持 *、精确主机与域名后缀。
func bypassesProxy(hostname, noProxy string) bool {
	host := strings.ToLower(hostname)
	for _, raw := range strings.Split(noProxy, ",") {
		entry := strings.ToLower(strings.TrimSpace(raw))
		if entry == "" {
			continue
		}
		if entry == "*" {
			return true
		}
		if strings.HasPrefix(entry, "[") {
			if end := strings.Index(entry, "]"); end >= 0 {
				entry = entry[1:end]
			}
		} else if idx := strings.LastIndex(entry, ":"); idx >= 0 && !strings.Contains(entry[:idx], ":") {
			entry = entry[:idx]
		}
		entry = strings.TrimPrefix(entry, ".")
		if entry == "" {
			continue
		}
		if host == entry || strings.HasSuffix(host, "."+entry) {
			return true
		}
	}
	return false
}

// parseEnvProxy 解析环境变量里的代理 URL；只接受 http / socks5 / socks5h 且不含凭据。
func parseEnvProxy(raw string) (*url.URL, error) {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" {
		return nil, fmt.Errorf("环境变量代理地址无效: %s", raw)
	}
	var scheme string
	switch strings.ToLower(parsed.Scheme) {
	case "http":
		scheme = "http"
	case "socks5", "socks5h":
		scheme = "socks5"
	default:
		return nil, fmt.Errorf("环境变量代理协议只支持 http / socks5: %s", raw)
	}
	if parsed.User != nil {
		return nil, errors.New("环境变量代理暂不支持用户名密码")
	}
	hostname := parsed.Hostname()
	if hostname == "" {
		return nil, fmt.Errorf("环境变量代理缺少主机: %s", raw)
	}
	port := 0
	if parsed.Port() != "" {
		value, err := strconv.Atoi(parsed.Port())
		if err != nil || value < 1 || value > 65535 {
			return nil, fmt.Errorf("环境变量代理端口无效: %s", raw)
		}
		port = value
	} else if scheme == "http" {
		port = 80
	} else {
		port = 1080
	}
	return &url.URL{Scheme: scheme, Host: net.JoinHostPort(hostname, strconv.Itoa(port))}, nil
}

// environmentProxy 按标准 HTTPS_PROXY/HTTP_PROXY/NO_PROXY 语义解析目标代理。
func environmentProxy(target *url.URL, env Env) (*url.URL, error) {
	hostname := target.Hostname()
	if isLoopbackHost(hostname) {
		return nil, nil
	}
	noProxy := firstEnv(env, "NO_PROXY", "no_proxy")
	if bypassesProxy(hostname, noProxy) {
		return nil, nil
	}
	var raw string
	if strings.EqualFold(target.Scheme, "https") {
		raw = firstEnv(env, "HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy")
	} else {
		raw = firstEnv(env, "HTTP_PROXY", "http_proxy")
	}
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	return parseEnvProxy(raw)
}

// firstEnv 取第一个非空环境变量值。
func firstEnv(env Env, names ...string) string {
	for _, name := range names {
		if env == nil {
			continue
		}
		if value := strings.TrimSpace(env(name)); value != "" {
			return value
		}
	}
	return ""
}
