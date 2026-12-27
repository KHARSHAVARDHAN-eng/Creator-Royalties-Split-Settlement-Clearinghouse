package seeds

import "embed"

// FS holds idempotent SQL seed scripts for local development and integration smoke tests.
//
//go:embed *.sql
var FS embed.FS
