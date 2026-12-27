package observability

import (
	"io"
	"log/slog"
	"regexp"
	"strings"
)

const maxLogErrorLen = 512

var (
	dsnSecretPattern    = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://)([^/\s:@]*):([^/\s@]+)@`)
	bearerSecretPattern = regexp.MustCompile(`(?i)(bearer\s+)[A-Za-z0-9._~+/=-]+`)
	kvSecretPattern     = regexp.MustCompile(`(?i)\b(password|passwd|secret|api_key|apikey|token)=([^\s,;]+)`)
)

// NewLogger creates a structured JSON slog.Logger with consistent service/environment fields.
func NewLogger(level slog.Level, service, env string, w io.Writer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level: level,
	})).With(
		slog.String("service", service),
		slog.String("env", env),
	)
}

// SanitizeError redacts embedded DSN credentials, bearer tokens, and key=value secrets
// from error strings and bounds their length so logs and DB error columns remain safe.
func SanitizeError(err error) string {
	if err == nil {
		return ""
	}
	return SanitizeString(err.Error())
}

// SanitizeString redacts sensitive credential substrings and bounds length.
func SanitizeString(raw string) string {
	cleaned := strings.TrimSpace(raw)
	if cleaned == "" {
		return ""
	}
	cleaned = dsnSecretPattern.ReplaceAllString(cleaned, "${1}[REDACTED]@")
	cleaned = bearerSecretPattern.ReplaceAllString(cleaned, "${1}[REDACTED]")
	cleaned = kvSecretPattern.ReplaceAllString(cleaned, "${1}=[REDACTED]")
	if len(cleaned) > maxLogErrorLen {
		return cleaned[:maxLogErrorLen] + "...[truncated]"
	}
	return cleaned
}
