// Package dove provides at-least-once message delivery. Handlers should
// deduplicate side effects by message ID. Use Memory for local applications
// and tests, or a transport submodule for a broker-backed publisher and source.
package dove
