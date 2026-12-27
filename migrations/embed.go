package migrations

import "embed"

// FS holds all SQL schema migration files in lexicographical execution order.
//
//go:embed *.sql
var FS embed.FS
