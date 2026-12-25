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
//
// The app is always one token of the subject, so that whoever may read
// Subjects(prefix, app) reads that app's events and no other's. Letters,
// digits, "-" and "_" stand for themselves and every other byte is written
// as "%" and two hexadecimal digits: the app acme.eu has
// shop.events.acme%2Eeu.order.paid. An event of no app has "_" in the app's
// place, and an app of that very name has "%5F".
func Subject(prefix, app string, t Type) string {
	return prefix + "." + token(app) + "." + string(t)
}

// Subjects returns the filter of the subjects of every event of app under
// prefix, such as shop.events.acme.>. An empty app takes every event under
// prefix.
func Subjects(prefix, app string) string {
	if app == "" {
		return prefix + ".>"
	}
	return prefix + "." + token(app) + ".>"
}

// Filter returns the filter of the subjects of the events of app whose types
// are those that types names: a type, such as order.paid, or a pattern in
// the wildcards of NATS, such as order.> or *.paid. An empty app takes the
// events of every app: shop.events.*.order.>.
func Filter(prefix, app, types string) string {
	if app == "" {
		return prefix + ".*." + types
	}
	return prefix + "." + token(app) + "." + types
}

// token returns app as one token of a subject.
func token(app string) string {
	switch app {
	case "":
		return "_"
	case "_":
		return "%5F"
	}
	var b strings.Builder
	for i := range len(app) {
		c := app[i]
		if c == '-' || c == '_' || '0' <= c && c <= '9' || 'A' <= c && c <= 'Z' || 'a' <= c && c <= 'z' {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

// Message is the body of an event, whose Data is that of its Type.
//
// The data of every event says which app it is of in "appId", and that of an
// event about a user, or by one, who that is in "userId", where HeadOf reads
// them. Names are in camel case, and Timestamp, when the event happened, is
// in UTC. The body has no version: a service adds types and fields, which a
// receiver ignores until it knows them, and gives what changes its meaning a
// new type.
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

// Head is what the body of every event says, whatever its type.
type Head struct {
	Type      Type
	Timestamp time.Time
	// AppID is the app whose event it is, empty for an event of no app.
	AppID string
	// UserID is the user whom the event is about, or who did what it tells
	// of: the ID of a user, or of a machine that acts as one. It is empty for
	// an event of nobody, such as a release.
	UserID string
}

// HeadOf returns the head of the event in body. A body without a type is
// malformed.
func HeadOf(body []byte) (Head, error) {
	m, err := Decode[struct {
		AppID  string `json:"appId"`
		UserID string `json:"userId"`
	}]("", body)
	if err == nil && m.Type == "" {
		err = errNoType
	}
	if err != nil {
		return Head{}, err
	}
	return Head{Type: m.Type, Timestamp: m.Timestamp, AppID: m.Data.AppID, UserID: m.Data.UserID}, nil
}

var errNoType = fmt.Errorf("%w: no type", ErrMalformed)

// TypeOf returns the type of the event in body. A body without one is
// malformed.
func TypeOf(body []byte) (Type, error) {
	var head struct {
		Type Type `json:"type"`
	}
	if err := json.Unmarshal(body, &head); err != nil {
		return "", fmt.Errorf("%w: %w", ErrMalformed, err)
	}
	if head.Type == "" {
		return "", errNoType
	}
	return head.Type, nil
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

// ForApp fails with an error matching ErrMalformed unless body is an event of
// app, by its data.appId. An empty app takes the events of every app. A
// receiver that serves one app checks its events so, whatever kept those of
// others from it.
func ForApp(body []byte, app string) error {
	if app == "" {
		return nil
	}
	h, err := HeadOf(body)
	if err == nil && h.AppID != app {
		err = fmt.Errorf("%w: %s is of the app %q, not of %q", ErrMalformed, h.Type, h.AppID, app)
	}
	return err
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
