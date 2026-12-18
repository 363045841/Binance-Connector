// Package network 管理 Connector 自身的出站网络配置：
// 配置持久化、运行期解析与本地控制面。它是代理配置的唯一所有者。
package network

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"binanceconnector/internal/protocol"
)

const (
	modeDirect      = "direct"
	modeEnvironment = "environment"
	modeManual      = "manual"
)

// Config 是校验后的出站网络配置；manual 时持有结构化代理端点。
type Config struct {
	mode  string
	proxy protocol.ConnectorProxyEndpoint
}

// DirectConfig 返回显式直连配置。
func DirectConfig() Config { return Config{mode: modeDirect} }

// DefaultConfig 返回配置文件缺失时的显式缺省配置：直连。
func DefaultConfig() Config { return Config{mode: modeDirect} }

// Mode 返回 direct / environment / manual。
func (c Config) Mode() string { return c.mode }

// ManualProxy 返回 manual 模式下的代理端点；其他模式返回 false。
func (c Config) ManualProxy() (protocol.ConnectorProxyEndpoint, bool) {
	if c.mode != modeManual {
		return protocol.ConnectorProxyEndpoint{}, false
	}
	return c.proxy, true
}

// MarshalJSON 按判别联合形状输出协议配置，不携带多余字段。
func (c Config) MarshalJSON() ([]byte, error) {
	switch c.mode {
	case modeDirect:
		return []byte(`{"mode":"direct"}`), nil
	case modeEnvironment:
		return []byte(`{"mode":"environment"}`), nil
	case modeManual:
		wire := struct {
			Mode  string                          `json:"mode"`
			Proxy protocol.ConnectorProxyEndpoint `json:"proxy"`
		}{Mode: modeManual, Proxy: c.proxy}
		return json.Marshal(wire)
	default:
		return nil, fmt.Errorf("invalid network mode: %q", c.mode)
	}
}

// exactKeys 校验 JSON 对象键集合与期望完全一致（additionalProperties=false）。
func exactKeys(raw json.RawMessage, allowed ...string) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return fmt.Errorf("必须为 JSON 对象: %w", err)
	}
	if fields == nil {
		return errors.New("必须为 JSON 对象")
	}
	for key := range fields {
		known := false
		for _, candidate := range allowed {
			if key == candidate {
				known = true
				break
			}
		}
		if !known {
			return fmt.Errorf("不允许的字段: %s", key)
		}
	}
	for _, key := range allowed {
		if _, ok := fields[key]; !ok {
			return fmt.Errorf("缺少必填字段: %s", key)
		}
	}
	return nil
}

// ParseConfig 严格校验网络配置 JSON；未知字段、缺字段与非法值一律拒绝。
func ParseConfig(data []byte) (Config, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return Config{}, fmt.Errorf("网络配置必须为 JSON 对象: %w", err)
	}
	var mode string
	if err := json.Unmarshal(fields["mode"], &mode); err != nil {
		return Config{}, errors.New("缺少字符串字段 mode")
	}
	switch mode {
	case modeDirect:
		if err := exactKeys(data, "mode"); err != nil {
			return Config{}, err
		}
		var wire protocol.DirectConnectorNetworkConfig
		if err := json.Unmarshal(data, &wire); err != nil {
			return Config{}, err
		}
		return DirectConfig(), nil
	case modeEnvironment:
		if err := exactKeys(data, "mode"); err != nil {
			return Config{}, err
		}
		var wire protocol.EnvironmentConnectorNetworkConfig
		if err := json.Unmarshal(data, &wire); err != nil {
			return Config{}, err
		}
		return Config{mode: modeEnvironment}, nil
	case modeManual:
		if err := exactKeys(data, "mode", "proxy"); err != nil {
			return Config{}, err
		}
		if err := exactKeys(fields["proxy"], "scheme", "host", "port"); err != nil {
			return Config{}, fmt.Errorf("proxy: %w", err)
		}
		var wire protocol.ManualConnectorNetworkConfig
		if err := json.Unmarshal(data, &wire); err != nil {
			return Config{}, err
		}
		host := strings.TrimSpace(wire.Proxy.Host)
		if host == "" || host != wire.Proxy.Host || strings.ContainsAny(host, " \t\r\n/") {
			return Config{}, errors.New("proxy.host 必须是主机名或 IP，不含空白、端口与路径")
		}
		wire.Proxy.Host = host
		return Config{mode: modeManual, proxy: wire.Proxy}, nil
	default:
		return Config{}, fmt.Errorf("mode 必须是 direct / environment / manual: %q", mode)
	}
}

// configPath 返回数据根目录下的 network.json 路径。
func configPath(rootDir string) string { return filepath.Join(rootDir, "network.json") }

// ReadConfig 读取网络配置；文件不存在返回 DefaultConfig，损坏时显式报错。
func ReadConfig(rootDir string) (Config, error) {
	data, err := os.ReadFile(configPath(rootDir))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return DefaultConfig(), nil
		}
		return Config{}, fmt.Errorf("读取 network.json 失败: %w", err)
	}
	return ParseConfig(bytes.TrimSpace(data))
}

// WriteConfig 原子写入网络配置并返回校验后的配置。
func WriteConfig(rootDir string, cfg Config) (Config, error) {
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return Config{}, err
	}
	normalized, err := ParseConfig(data)
	if err != nil {
		return Config{}, err
	}
	encoded, err := json.MarshalIndent(normalized, "", "  ")
	if err != nil {
		return Config{}, err
	}
	if err := os.MkdirAll(rootDir, 0o755); err != nil {
		return Config{}, fmt.Errorf("创建数据目录失败: %w", err)
	}
	target := configPath(rootDir)
	temp := target + ".tmp"
	if err := os.WriteFile(temp, append(encoded, '\n'), 0o600); err != nil {
		return Config{}, fmt.Errorf("写入 network.json 失败: %w", err)
	}
	if err := os.Rename(temp, target); err != nil {
		_ = os.Remove(temp)
		return Config{}, fmt.Errorf("替换 network.json 失败: %w", err)
	}
	return normalized, nil
}
