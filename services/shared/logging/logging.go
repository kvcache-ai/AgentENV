package logging

import (
	"fmt"
	"os"
	"strings"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"gopkg.in/natefinch/lumberjack.v2"
)

func New(level string, format string) (*zap.Logger, error) {
	cfg := zap.NewProductionConfig()
	cfg.EncoderConfig.TimeKey = "ts"
	cfg.EncoderConfig.EncodeTime = zapcore.ISO8601TimeEncoder
	resolvedFormat, err := resolveFormat(format, stdoutLooksInteractive())
	if err != nil {
		return nil, err
	}
	cfg.Encoding = resolvedFormat
	lvl := zapcore.InfoLevel
	_ = lvl.UnmarshalText([]byte(strings.ToLower(level)))
	cfg.Level = zap.NewAtomicLevelAt(lvl)
	path := strings.TrimSpace(os.Getenv("AENV_SERVICE_LOG_FILE"))
	if path == "" {
		return cfg.Build()
	}
	// Keep the container stream and mirror JSON events for the dashboard.
	file := &lumberjack.Logger{Filename: path, MaxSize: 2, MaxBackups: 1}
	return cfg.Build(zap.WrapCore(func(core zapcore.Core) zapcore.Core {
		return zapcore.NewTee(core, zapcore.NewCore(zapcore.NewJSONEncoder(cfg.EncoderConfig), zapcore.AddSync(file), cfg.Level))
	}))
}

func resolveFormat(format string, interactive bool) (string, error) {
	switch strings.ToLower(strings.TrimSpace(format)) {
	case "", "auto":
		if interactive {
			return "console", nil
		}
		return "json", nil
	case "console", "json":
		return strings.ToLower(strings.TrimSpace(format)), nil
	default:
		return "", fmt.Errorf("unsupported log format %q", format)
	}
}

func stdoutLooksInteractive() bool {
	info, err := os.Stdout.Stat()
	if err != nil {
		return false
	}
	return (info.Mode() & os.ModeCharDevice) != 0
}
