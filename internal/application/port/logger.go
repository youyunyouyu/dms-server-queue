package port

// Field 表示一条结构化日志字段。
type Field struct {
	Key   string
	Value any
}

// F 构造一个结构化日志字段。
func F(key string, value any) Field {
	return Field{Key: key, Value: value}
}

// Logger 是应用核心依赖的最小结构化日志端口，由基础设施适配器实现。
type Logger interface {
	Debug(msg string, fields ...Field)
	Info(msg string, fields ...Field)
	Warn(msg string, fields ...Field)
	Error(msg string, fields ...Field)
}
