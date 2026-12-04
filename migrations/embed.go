// Package migrations embeds the goose SQL migrations into the binary so the
// service can migrate itself at startup without files on disk.
package migrations

import "embed"

//go:embed *.sql
var FS embed.FS
