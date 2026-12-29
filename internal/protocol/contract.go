// 本文件只做生成协议契约的本地类型别名入口，不定义任何字段或枚举值；
// 协议定义唯一来源是主仓 protocol/generated/go。
package protocol

import contract "github.com/363045841/KLineChartQuant/protocol/generated/go"

type (
	Bar                               = contract.Bar
	BarAggregation                    = contract.BarAggregation
	BarCapability                     = contract.BarCapability
	BarFrame                          = contract.BarFrame
	BarFrameState                     = contract.BarFrameState
	BarsData                          = contract.BarsData
	BarsRequest                       = contract.BarsRequest
	Capabilities                      = contract.Capabilities
	ConnectorNetworkTestFailure       = contract.ConnectorNetworkTestFailure
	ConnectorNetworkTestResult        = contract.ConnectorNetworkTestResult
	ConnectorNetworkTestStage         = contract.ConnectorNetworkTestStage
	ConnectorNetworkTestSuccess       = contract.ConnectorNetworkTestSuccess
	ConnectorProxyEndpoint            = contract.ConnectorProxyEndpoint
	DayBoundary                       = contract.DayBoundary
	DirectConnectorNetworkConfig      = contract.DirectConnectorNetworkConfig
	EnvironmentConnectorNetworkConfig = contract.EnvironmentConnectorNetworkConfig
	ErrorBody                         = contract.ErrorBody
	ErrorEnvelope                     = contract.ErrorEnvelope
	FootprintBar                      = contract.FootprintBar
	FootprintCapability               = contract.FootprintCapability
	FootprintCell                     = contract.FootprintCell
	FootprintData                     = contract.FootprintData
	FootprintRequest                  = contract.FootprintRequest
	HelloFrame                        = contract.HelloFrame
	InstrumentDescriptor              = contract.InstrumentDescriptor
	InstrumentSearchData              = contract.InstrumentSearchData
	InstrumentSearchRequest           = contract.InstrumentSearchRequest
	InstrumentType                    = contract.InstrumentType
	KLineAdjustment                   = contract.KLineAdjustment
	KLinePeriod                       = contract.KLinePeriod
	ManualConnectorNetworkConfig      = contract.ManualConnectorNetworkConfig
	MarketModel                       = contract.MarketModel
	OlderDataStatus                   = contract.OlderDataStatus
	PingFrame                         = contract.PingFrame
	ProbeData                         = contract.ProbeData
	ProtocolErrorCode                 = contract.ProtocolErrorCode
	ProtocolVersion                   = contract.ProtocolVersion
	QuoteFrame                        = contract.QuoteFrame
	SessionRange                      = contract.SessionRange
	SnapshotFrame                     = contract.SnapshotFrame
	SourceCapabilities                = contract.SourceCapabilities
	StatusFrame                       = contract.StatusFrame
	StreamQuote                       = contract.StreamQuote
	StreamStatus                      = contract.StreamStatus
	SuccessEnvelope                   = contract.SuccessEnvelope
	VolumeUnit                        = contract.VolumeUnit
)

const (
	BarAggregationOriginal                  = contract.BarAggregationOriginal
	BarFrameTypeBar                         = contract.BarFrameTypeBar
	ConnectorNetworkTestFailureStatusFailed = contract.ConnectorNetworkTestFailureStatusFailed
	ConnectorNetworkTestStageProxyConnect   = contract.ConnectorNetworkTestStageProxyConnect
	ConnectorNetworkTestStageProxyHandshake = contract.ConnectorNetworkTestStageProxyHandshake
	ConnectorNetworkTestStageUpstream       = contract.ConnectorNetworkTestStageUpstream
	ConnectorNetworkTestSuccessStatusOk     = contract.ConnectorNetworkTestSuccessStatusOk
	HelloFrameTypeHello                     = contract.HelloFrameTypeHello
	KLineAdjustmentNone                     = contract.KLineAdjustmentNone
	MarketDataStatusOffline                 = contract.MarketDataStatusOffline
	MarketDataStatusOnline                  = contract.MarketDataStatusOnline
	OlderDataStatusExhausted                = contract.OlderDataStatusExhausted
	OlderDataStatusUnknown                  = contract.OlderDataStatusUnknown
	PingFrameTypePing                       = contract.PingFrameTypePing
	ProtocolVersionA2                       = contract.ProtocolVersionA2
	QuoteFrameTypeQuote                     = contract.QuoteFrameTypeQuote
	SnapshotFrameTypeSnapshot               = contract.SnapshotFrameTypeSnapshot
	StatusFrameTypeStatus                   = contract.StatusFrameTypeStatus
	StreamStatusLive                        = contract.StreamStatusLive
	StreamStatusNoData                      = contract.StreamStatusNoData
	StreamStatusUpstreamError               = contract.StreamStatusUpstreamError
)
