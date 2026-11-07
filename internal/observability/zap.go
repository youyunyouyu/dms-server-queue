package observability

import (
	"os"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"dms-server-queue/internal/application/port"
)

// serviceName 是日志中的服务基线字段。
const serviceName = "dms-queue"

// ZapLogger 把核心日志端口的调用转换为 Zap 结构化日志。
type ZapLogger struct {
	logger *zap.Logger
}

// NewLogger 创建 JSON 格式的 Zap logger，并返回核心使用的 Logger 端口视图。
// 调用方负责在退出前调用返回的 *zap.Logger.Sync() 刷新日志。
func NewLogger(level zapcore.Level) (*zap.Logger, port.Logger) {
	encoderConfig := zap.NewProductionEncoderConfig()
	encoderConfig.TimeKey = "ts"
	encoderConfig.EncodeTime = zapcore.ISO8601TimeEncoder
	encoderConfig.EncodeLevel = zapcore.LowercaseLevelEncoder

	core := zapcore.NewCore(
		zapcore.NewJSONEncoder(encoderConfig),
		zapcore.Lock(os.Stdout),
		level,
	)
	base := zap.New(core).With(zap.String("service", serviceName))
	return base, &ZapLogger{logger: base}
}

func (l *ZapLogger) Debug(msg string, fields ...port.Field) {
	l.logger.Debug(msg, zapFields(fields)...)
}

func (l *ZapLogger) Info(msg string, fields ...port.Field) {
	l.logger.Info(msg, zapFields(fields)...)
}

func (l *ZapLogger) Warn(msg string, fields ...port.Field) {
	l.logger.Warn(msg, zapFields(fields)...)
}

func (l *ZapLogger) Error(msg string, fields ...port.Field) {
	l.logger.Error(msg, zapFields(fields)...)
}

// zapFields 把核心层的中立字段转换为 Zap 字段，核心层不感知 Zap 类型。
func zapFields(fields []port.Field) []zap.Field {
	zapFieldList := make([]zap.Field, 0, len(fields))
	for _, field := range fields {
		zapFieldList = append(zapFieldList, zap.Any(field.Key, field.Value))
	}
	return zapFieldList
}

// AsynqLogger 把 Asynq 的非结构化日志桥接到 Zap，避免 Asynq 使用标准库日志输出。
type AsynqLogger struct {
	logger *zap.SugaredLogger
}

// NewAsynqLogger 创建 Asynq 日志桥。
func NewAsynqLogger(base *zap.Logger) *AsynqLogger {
	return &AsynqLogger{logger: base.Sugar()}
}

func (l *AsynqLogger) Debug(args ...interface{}) {
	l.logger.Debug(args...)
}

func (l *AsynqLogger) Info(args ...interface{}) {
	l.logger.Info(args...)
}

func (l *AsynqLogger) Warn(args ...interface{}) {
	l.logger.Warn(args...)
}

func (l *AsynqLogger) Error(args ...interface{}) {
	l.logger.Error(args...)
}

// Fatal 降级为 Error：当前 Asynq 不会调用该方法，避免桥接层直接终止进程。
func (l *AsynqLogger) Fatal(args ...interface{}) {
	l.logger.Error(args...)
}
