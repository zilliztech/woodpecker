// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package logger

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/zilliztech/woodpecker/common/config"
)

type contextKey string

// Cooldown permits a log message immediately and then at most once per
// interval. Keep one per source so a noisy reader cannot silence another.
type Cooldown struct {
	next atomic.Int64
}

func (c *Cooldown) Allow(interval time.Duration) bool {
	now := time.Now().UnixNano()
	next := c.next.Load()
	return now >= next && c.next.CompareAndSwap(next, now+interval.Nanoseconds())
}

var (
	stdoutOutput = newAsyncOutput(os.Stdout, resolveOutputPolicy(config.AsyncWriteConfig{}))

	// _globalAtomicLevel is the shared level controller. All loggers — including
	// those cloned into contexts via WithFields — reference this atomic level,
	// so SetLevel takes effect immediately for every outstanding logger.
	_globalAtomicLevel = zap.NewAtomicLevelAt(zap.InfoLevel)
	_globalLogger      atomic.Value // stores *zap.Logger
	_currentLevel      atomic.Value // stores string: "debug", "info", "warn", "error"
	initLogOnce        sync.Once
	customEncoder      = "_WpCustomTextEncoder_"
	CtxLogKey          = contextKey("_WpLogger_")
	validLevels        = map[string]zapcore.Level{
		"debug": zap.DebugLevel,
		"info":  zap.InfoLevel,
		"warn":  zap.WarnLevel,
		"error": zap.ErrorLevel,
	}
)

func init() {
	encodeFormat := "text"
	registerErr := zap.RegisterEncoder(customEncoder, func(encoderConfig zapcore.EncoderConfig) (zapcore.Encoder, error) {
		return NewTextEncoderByConfig(encodeFormat), nil
	})
	if registerErr != nil {
		panic(registerErr)
	}
	_globalLogger.Store(newLogger(encodeFormat, stdoutOutput))
	_currentLevel.Store("info")
}

func InitLogger(cfg *config.Configuration) {
	initLogOnce.Do(func() {
		stdoutOutput.configure(resolveOutputPolicy(cfg.Log.AsyncWrite))
		logLevel := cfg.Log.Level
		if len(logLevel) == 0 {
			logLevel = "info"
		}
		if lvl, ok := validLevels[logLevel]; ok {
			_globalAtomicLevel.SetLevel(lvl)
			_currentLevel.Store(logLevel)
		}
	})
}

// GetLevel returns the current global log level.
func GetLevel() string {
	v := _currentLevel.Load()
	if v == nil {
		return "info"
	}
	return v.(string)
}

// SetLevel changes the global log level at runtime.
// Valid levels: "debug", "info", "warn", "error".
// The change applies to every logger derived from the global logger,
// including ones previously stored in a context via WithFields.
func SetLevel(level string) error {
	lvl, ok := validLevels[level]
	if !ok {
		return fmt.Errorf("invalid log level %q: must be one of debug, info, warn, error", level)
	}
	_globalAtomicLevel.SetLevel(lvl)
	_currentLevel.Store(level)
	return nil
}

func globalLogger() *zap.Logger {
	return _globalLogger.Load().(*zap.Logger)
}

// ReplaceGlobals swaps the global logger for l and returns a function that
// restores the previous logger.
//
// FOR TESTS ONLY. It exists so tests can capture log output (e.g. via a
// zaptest/observer core), since Ctx/WithFields always derive from the global
// logger. Do not call this from production code.
func ReplaceGlobals(l *zap.Logger) func() {
	prev := _globalLogger.Load()
	_globalLogger.Store(l)
	return func() {
		if prev != nil {
			_globalLogger.Store(prev.(*zap.Logger))
		}
	}
}

func Ctx(ctx context.Context) *zap.Logger {
	if ctx == nil {
		return globalLogger()
	}
	if ctxLogger, ok := ctx.Value(CtxLogKey).(*zap.Logger); ok {
		return ctxLogger
	}
	return globalLogger()
}

// newLogger builds the single global logger whose level is driven by
// _globalAtomicLevel. Runtime level changes go through that atomic, not
// through constructing a new logger.
func newLogger(format string, output *asyncOutput) *zap.Logger {
	cfg := zap.NewDevelopmentEncoderConfig()
	cfg.EncodeTime = customTimeEncoder
	cfg.EncodeLevel = zapcore.CapitalColorLevelEncoder
	cfg.EncodeCaller = zapcore.ShortCallerEncoder
	cfg.EncodeDuration = zapcore.StringDurationEncoder
	var enc zapcore.Encoder
	switch format {
	case "text":
		enc = NewTextEncoderByConfig(format)
	case "json":
		enc = zapcore.NewJSONEncoder(cfg)
	default:
		enc = zapcore.NewConsoleEncoder(cfg)
	}
	core := &asyncCore{LevelEnabler: _globalAtomicLevel, encoder: enc, output: output}
	return zap.New(core, zap.Development(), zap.AddCaller(), zap.AddStacktrace(zap.WarnLevel))
}

func customTimeEncoder(t time.Time, enc zapcore.PrimitiveArrayEncoder) {
	enc.AppendString(t.Format("2006/01/02 15:04:05.000 -07:00")) // custom time format
}

// ============= logger with trace context ===========
func WithFields(ctx context.Context, fields ...zap.Field) context.Context {
	var zLogger *zap.Logger
	// get zap logger template
	if ctxLogger, ok := ctx.Value(CtxLogKey).(*zap.Logger); ok {
		zLogger = ctxLogger
	} else {
		zLogger = Ctx(ctx)
	}
	// clone a new logger with fields
	newZLogger := zLogger.With(fields...)
	// set it to context
	return context.WithValue(ctx, CtxLogKey, newZLogger)
}

// WithFieldsReplace replaces existing fields instead of accumulating them
func WithFieldsReplace(ctx context.Context, fields ...zap.Field) context.Context {
	// Always start from the base logger to avoid field accumulation
	baseLogger := Ctx(context.Background())
	newZLogger := baseLogger.With(fields...)
	return context.WithValue(ctx, CtxLogKey, newZLogger)
}

// NewIntentCtx creates a new context with intent information and returns it along with a span.
func NewIntentCtx(scopeName string, intent string) (context.Context, trace.Span) {
	return NewIntentCtxWithParent(context.Background(), scopeName, intent)
}

func NewIntentCtxWithParent(parent context.Context, scopeName string, intent string) (context.Context, trace.Span) {
	return NewIntentCtxWithOptions(parent, scopeName, intent)
}

// NewIntentCtxWithOptions supplies span options at creation so sampling can
// inspect links. NewIntentCtxWithParent retains its existing function signature.
func NewIntentCtxWithOptions(parent context.Context, scopeName string, intent string, options ...trace.SpanStartOption) (context.Context, trace.Span) {
	intentCtx, initSpan := otel.Tracer(scopeName).Start(parent, intent, options...)
	// Use WithFieldsReplace to avoid accumulating duplicate scope/intent fields
	intentCtx = WithFieldsReplace(intentCtx,
		zap.String("scope", scopeName),
		zap.String("intent", intent),
		zap.String("traceID", initSpan.SpanContext().TraceID().String()))
	return intentCtx, initSpan
}

// SetupSpan add span into ctx values.
// Also setup logger in context with tracerID field.
func SetupSpan(ctx context.Context, span trace.Span) context.Context {
	ctx = trace.ContextWithSpan(ctx, span)
	ctx = WithFields(ctx, zap.Stringer("traceID", span.SpanContext().TraceID()))
	return ctx
}

// Propagate passes span context into a new ctx with different lifetime.
// Also setup logger in new context with traceID field.
func Propagate(ctx, newRoot context.Context) context.Context {
	spanCtx := trace.SpanContextFromContext(ctx)

	newCtx := trace.ContextWithSpanContext(newRoot, spanCtx)
	return WithFields(newCtx, zap.Stringer("traceID", spanCtx.TraceID()))
}
