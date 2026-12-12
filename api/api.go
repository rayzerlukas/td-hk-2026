// Package api holds the machine-readable description of the engine's HTTP
// API. The document is written by hand; the tests next to it and in
// app/web/controller fail when it falls behind the routes or the rule
// language's registries.
package api

import _ "embed"

//go:embed openapi.json
var openAPI []byte

// OpenAPI returns the OpenAPI 3.1 document as JSON. The slice is shared and
// must not be changed.
func OpenAPI() []byte {
	return openAPI
}
