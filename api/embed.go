// Package api embeds the OpenAPI contract so the server can serve it and the
// tests can validate responses against the exact same file.
package api

import _ "embed"

//go:embed openapi.yaml
var Spec []byte
