package port

import "context"

// CentrifugoPublisher 是 Centrifugo HTTP API Publish 端口。
// 适配器层用 net/http 实现 POST /api/publish；Application 层不感知 HTTP API 细节。
//
// 用途：Consumer direct 模式下，PHP 处理完设备消息后用此端口推送处理结果到指定频道。
// 其他未来可能的推送场景（如 Worker 端推送）也可以复用。
type CentrifugoPublisher interface {
	// Publish 向指定频道发布 JSON 数据。
	// data 为 JSON 序列化后的字节（适配器会原样放入 {"data": <raw data>}）。
	// channel 为完整频道名称，如 "$device:results"。
	//
	// 返回 error：HTTP 网络失败、认证失败、服务端 4xx/5xx → 调用方决定日志和重试策略。
	Publish(ctx context.Context, channel string, data []byte) error
}
