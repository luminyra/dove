// Package dove provides at-least-once message delivery. Handlers should
// deduplicate side effects by message ID. Use Memory for local applications
// and tests, or a transport submodule for a broker-backed publisher and source.
//
// A DirectBroker pushes messages to the receivers of a named inbox, such as
// the node that holds a client connection, at most once and without storage,
// and an Inbox handles them. Use Direct in process or a transport submodule.
package dove
