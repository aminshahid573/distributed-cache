package logging

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type contextKey string

const (
	RequestIDKey    contextKey = "request_id"
	headerRequestID            = "X-Request-ID"
)

// Logger returns a logger with request context fields.
func Logger(ctx context.Context, base *slog.Logger) *slog.Logger {
	if base == nil {
		base = slog.Default()
	}
	reqID, ok := ctx.Value(RequestIDKey).(string)
	if ok {
		return base.With(slog.String("request_id", reqID))
	}
	return base
}

// HTTPMiddleware adds request ID and logging to HTTP requests.
func HTTPMiddleware(logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			reqID := r.Header.Get(headerRequestID)
			if reqID == "" {
				reqID = uuid.New().String()
			}

			// Add to context
			ctx := context.WithValue(r.Context(), RequestIDKey, reqID)
			r = r.WithContext(ctx)

			// Add to response header
			w.Header().Set(headerRequestID, reqID)

			// Wrap writer to capture status code
			ww := &responseWriter{ResponseWriter: w, status: http.StatusOK}

			next.ServeHTTP(ww, r)

			duration := time.Since(start)
			logger.Info("http request",
				slog.String("request_id", reqID),
				slog.String("method", r.Method),
				slog.String("path", r.URL.Path),
				slog.Int("status", ww.status),
				slog.Duration("duration", duration),
				slog.String("ip", r.RemoteAddr),
			)
		})
	}
}

type responseWriter struct {
	http.ResponseWriter
	status int
}

func (w *responseWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

// GRPCMiddlewareUnary adds request ID and logging to gRPC unary requests.
func GRPCMiddlewareUnary(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		start := time.Now()

		// Extract request ID from metadata
		var reqID string
		md, ok := metadata.FromIncomingContext(ctx)
		if ok {
			ids := md.Get(headerRequestID)
			if len(ids) > 0 {
				reqID = ids[0]
			}
		}
		if reqID == "" {
			reqID = uuid.New().String()
		}

		// Add to context
		ctx = context.WithValue(ctx, RequestIDKey, reqID)

		resp, err := handler(ctx, req)

		duration := time.Since(start)
		status := "OK"
		if err != nil {
			status = "ERROR"
		}

		logger.Info("grpc request",
			slog.String("request_id", reqID),
			slog.String("method", info.FullMethod),
			slog.String("status", status),
			slog.Duration("duration", duration),
		)

		return resp, err
	}
}

// SetupLogger configures the default logger.
func SetupLogger(level string, format string) *slog.Logger {
	var logLevel slog.Level
	switch level {
	case "debug":
		logLevel = slog.LevelDebug
	case "info":
		logLevel = slog.LevelInfo
	case "warn":
		logLevel = slog.LevelWarn
	case "error":
		logLevel = slog.LevelError
	default:
		logLevel = slog.LevelInfo
	}

	opts := &slog.HandlerOptions{
		Level: logLevel,
	}

	var handler slog.Handler
	if format == "json" {
		handler = slog.NewJSONHandler(os.Stdout, opts)
	} else {
		handler = slog.NewTextHandler(os.Stdout, opts)
	}

	return slog.New(handler)
}
