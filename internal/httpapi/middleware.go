package httpapi

import (
	"context"
	"log/slog"
	"net/http"
	"runtime/debug"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"
)

// requestInfo is shared by the middleware and the handler for one request.
// Outer middleware cannot see the matched route, so the per-route wrapper
// writes it here, and writeProblem records the outcome code.
type requestInfo struct {
	id      string
	route   string
	outcome string
}

type ctxKey struct{}

func infoFrom(ctx context.Context) *requestInfo {
	if ri, ok := ctx.Value(ctxKey{}).(*requestInfo); ok {
		return ri
	}
	return &requestInfo{}
}

func requestIDFrom(ctx context.Context) string { return infoFrom(ctx).id }

func setOutcome(ctx context.Context, code string) { infoFrom(ctx).outcome = code }

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	if s.status == 0 {
		s.status = code
	}
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusRecorder) Write(b []byte) (int, error) {
	if s.status == 0 {
		s.status = http.StatusOK
	}
	return s.ResponseWriter.Write(b)
}

// validRequestID accepts a caller-supplied id of at most 128 printable ASCII
// characters, so a hostile header cannot inject newlines into logs.
func validRequestID(s string) bool {
	if s == "" || len(s) > 128 {
		return false
	}
	for _, c := range s {
		if c < 0x21 || c > 0x7e {
			return false
		}
	}
	return true
}

// observe assigns the request id, recovers panics, applies the request
// deadline, and emits one access log line and the HTTP metrics per request.
func (a *server) observe(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		ri := &requestInfo{route: "unmatched"}
		if ri.id = r.Header.Get("X-Request-ID"); !validRequestID(ri.id) {
			ri.id = uuid.NewString()
		}
		w.Header().Set("X-Request-ID", ri.id)

		ctx, cancel := context.WithTimeout(context.WithValue(r.Context(), ctxKey{}, ri), a.requestTimeout)
		defer cancel()
		r = r.WithContext(ctx)
		rec := &statusRecorder{ResponseWriter: w}

		defer func() {
			if p := recover(); p != nil {
				a.log.ErrorContext(ctx, "panic", "request_id", ri.id, "panic", p, "stack", string(debug.Stack()))
				if rec.status == 0 {
					writeProblem(rec, r, newProblem(r, codeInternal, "an unexpected error occurred"))
				}
			}
			status := rec.status
			if status == 0 {
				status = http.StatusOK
			}
			elapsed := time.Since(started)
			a.metrics.ObserveHTTP(ri.route, r.Method, status, elapsed)
			attrs := []any{
				"request_id", ri.id, "method", r.Method, "route", ri.route,
				"status", status, "duration_ms", elapsed.Milliseconds(),
			}
			if sc := trace.SpanContextFromContext(ctx); sc.HasTraceID() {
				attrs = append(attrs, "trace_id", sc.TraceID().String())
			}
			if ri.outcome != "" {
				attrs = append(attrs, "code", ri.outcome)
			}
			level := slog.LevelInfo
			if status >= 500 {
				level = slog.LevelError
			}
			a.log.Log(ctx, level, "http_request", attrs...)
		}()
		next.ServeHTTP(rec, r)
	})
}
