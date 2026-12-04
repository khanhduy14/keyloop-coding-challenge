// Package config loads service configuration from environment variables.
// Startup fails fast on a missing or malformed value instead of running with a
// silently wrong default.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
)

// Config is the fully validated runtime configuration.
type Config struct {
	DatabaseURL     string
	HTTPAddr        string
	LogLevel        slog.Level
	ShutdownTimeout time.Duration
	// OTLPEndpoint only switches tracing on. The OTLP exporter reads
	// OTEL_EXPORTER_OTLP_ENDPOINT itself, so the value is not passed further.
	OTLPEndpoint string
	ServiceName  string
}

// Load reads configuration through getenv (os.Getenv in production, a map in
// tests) and returns every problem at once so an operator can fix them in one pass.
func Load(getenv func(string) string) (Config, error) {
	cfg := Config{
		DatabaseURL:     getenv("DATABASE_URL"),
		HTTPAddr:        withDefault(getenv("HTTP_ADDR"), ":8080"),
		LogLevel:        slog.LevelInfo,
		ShutdownTimeout: 10 * time.Second,
		OTLPEndpoint:    getenv("OTEL_EXPORTER_OTLP_ENDPOINT"),
		ServiceName:     withDefault(getenv("OTEL_SERVICE_NAME"), "scheduler"),
	}

	var errs []error
	if cfg.DatabaseURL == "" {
		errs = append(errs, errors.New("DATABASE_URL is required"))
	}
	if raw := getenv("LOG_LEVEL"); raw != "" {
		if err := cfg.LogLevel.UnmarshalText([]byte(strings.ToUpper(raw))); err != nil {
			errs = append(errs, fmt.Errorf("LOG_LEVEL %q: must be debug, info, warn, or error", raw))
		}
	}
	if raw := getenv("SHUTDOWN_TIMEOUT"); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			errs = append(errs, fmt.Errorf("SHUTDOWN_TIMEOUT %q: must be a positive Go duration such as 10s", raw))
		} else {
			cfg.ShutdownTimeout = d
		}
	}
	if err := errors.Join(errs...); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func withDefault(v, def string) string {
	if v == "" {
		return def
	}
	return v
}
