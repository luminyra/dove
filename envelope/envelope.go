// Package envelope is what the event packages of services share: the type of
// an event and the patterns that name types, the subjects it is published on,
// and the JSON body around its data, which a webhook and a message broker
// carry alike.
//
// It is a module of its own that imports only the standard library, so that
// a service can decode events without a broker's client or dove itself. A
// service's event package declares its types and data, and aliases the rest:
//
//	type Type = envelope.Type
//	type Message[D any] = envelope.Message[D]
//
// To consume events with dove, pass the function that handles a body to
// dove.EventHandler together with ErrMalformed.
package envelope

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// Type says what an event tells of, such as user.created. A service may add
// types, which a receiver acknowledges and ignores.
type Type string

// Matches reports whether t is one that pattern names: the type itself, a
// prefix ending in "*", such as "user.*", or "*" for every type.
func (t Type) Matches(pattern string) bool {
	if prefix, ok := strings.CutSuffix(pattern, "*"); ok {
		return strings.HasPrefix(string(t), prefix)
	}
	return string(t) == pattern
}

// MatchesAny reports whether t matches one of patterns, or patterns is
// empty, which takes every type.
func (t Type) MatchesAny(patterns []string) bool {
	return len(patterns) == 0 || slices.ContainsFunc(patterns, t.Matches)
}

// Subject returns the subject that a service publishes the events of type t
// of app on: prefix, app and t, joined by dots, such as
// shop.events.acme.order.paid.
func Subject(prefix, app string, t Type) string {
	return prefix + "." + app + "." + string(t)
}

// Subjects returns the filter of the subjects of every event of app under
// prefix, such as shop.events.acme.>. An empty app takes every event under
// prefix.
func Subjects(prefix, app string) string {
	if app != "" {
		prefix += "." + app
	}
	return prefix + ".>"
}

// Message is the body of an event, whose Data is that of its Type. A service
// whose body has other fields declares its own and decodes it with Unmarshal.
type Message[D any] struct {
	// ID identifies the event: the Webhook-Id header of a webhook and the ID
	// of a dove.Message. A repeated delivery carries the same ID, so use it
	// to drop an event already handled. It is not part of the body.
	ID        string    `json:"-"`
	Type      Type      `json:"type"`
	Timestamp time.Time `json:"timestamp"`
	Data      D         `json:"data"`
}

// ErrMalformed marks a body that is not an event, or whose data does not have
// the form of its type. No retry can handle it: a consumer should drop it.
var ErrMalformed = errors.New("malformed event body")

// Unmarshal decodes body as an M, the whole body of an event. Its error
// matches ErrMalformed.
func Unmarshal[M any](body []byte) (M, error) {
	var m M
	if err := json.Unmarshal(body, &m); err != nil {
		var zero M
		return zero, fmt.Errorf("%w: %w", ErrMalformed, err)
	}
	return m, nil
}

// TypeOf returns the type of the event in body, which is empty when body
// names none.
func TypeOf(body []byte) (Type, error) {
	head, err := Unmarshal[struct {
		Type Type `json:"type"`
	}](body)
	return head.Type, err
}

// Decode decodes body, the event whose ID is id, as a Message of D, the data
// of its type.
func Decode[D any](id string, body []byte) (Message[D], error) {
	var m Message[D]
	if err := json.Unmarshal(body, &m); err != nil {
		return Message[D]{}, fmt.Errorf("%w: %w", ErrMalformed, err)
	}
	m.ID = id
	return m, nil
}

// Deliver decodes body, the event whose ID is id, and gives it to handle,
// whose error it returns as it is. A nil handle drops the event undecoded.
func Deliver[D any](ctx context.Context, id string, body []byte, handle func(context.Context, Message[D]) error) error {
	if handle == nil {
		return nil
	}
	m, err := Decode[D](id, body)
	if err != nil {
		return err
	}
	return handle(ctx, m)
}
