// Package migrations embeds the SQL schema migrations so the binary can
// migrate its own database on start.
package migrations

import "embed"

// FS holds the numbered up/down migration files.
//
//go:embed *.sql
var FS embed.FS
