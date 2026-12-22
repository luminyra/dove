package envelope_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/luminyra/dove/envelope"
)

func TestMatches(t *testing.T) {
	for _, c := range []struct {
		t       envelope.Type
		pattern string
		want    bool
	}{
		{"session.ended", "session.ended", true},
		{"session.ended", "session.*", true},
		{"session.ended", "*", true},
		{"session.ended", "user.*", false},
		{"session.ended", "session", false},
		{"session.ended", "session.ende", false},
		{"session.ended", "", false},
	} {
		if got := c.t.Matches(c.pattern); got != c.want {
			t.Errorf("%s matches %q: %v", c.t, c.pattern, got)
		}
	}
	deleted := envelope.Type("user.deleted")
	if !deleted.MatchesAny(nil) || !deleted.MatchesAny([]string{"session.*", "user.deleted"}) || deleted.MatchesAny([]string{"session.*"}) {
		t.Error("MatchesAny")
	}
}

// The subjects that services publish on and subscribe to.
func TestSubjects(t *testing.T) {
	for _, c := range []struct{ got, want string }{
		{envelope.Subject("lark.events", "app-1", "message.created"), "lark.events.app-1.message.created"},
		{envelope.Subject("till.events", "shop", "payment.succeeded"), "till.events.shop.payment.succeeded"},
		{envelope.Subjects("bell.events", "shop"), "bell.events.shop.>"},
		{envelope.Subjects("ward.events", ""), "ward.events.>"},
	} {
		if c.got != c.want {
			t.Errorf("got %s, want %s", c.got, c.want)
		}
	}
}

// Bodies on the wire: what services publish today must not change by a byte.
func TestMessageWire(t *testing.T) {
	const (
		ward = `{"type":"session.ended","timestamp":"2026-12-15T08:00:00Z","data":{"appId":"app","userId":"u","sessionId":"s","reason":"logout","endTime":"2026-12-15T08:00:00Z","device":{"deviceId":"","platform":"","name":"","model":"","appVersion":""}}}`
		lark = `{"type":"message.created","timestamp":"2026-12-15T09:30:00Z","data":{"appId":"app","conversationId":"7340","conversationType":"group","seq":"3","messageId":"9007199254740993","senderId":"ada","kind":"text","clientMsgId":"c1","createdAt":"2026-12-15T09:30:00Z","content":{"text":"hi @bot"}}}`
		zero = `{"type":"","timestamp":"0001-01-01T00:00:00Z","data":null}`
	)
	for _, body := range []string{ward, lark, zero} {
		m, err := envelope.Decode[json.RawMessage]("evt_1", []byte(body))
		if err != nil || m.ID != "evt_1" {
			t.Fatal(m, err)
		}
		if again, err := json.Marshal(m); err != nil || string(again) != body {
			t.Errorf("got  %s\nwant %s\n%v", again, body, err)
		}
	}
	// A time keeps its fraction and zone.
	at := time.Date(2026, 12, 15, 8, 0, 0, 120_000_000, time.FixedZone("", 8*3600))
	body, err := json.Marshal(envelope.Message[any]{ID: "not in the body", Type: "a.b", Timestamp: at})
	if want := `{"type":"a.b","timestamp":"2026-12-15T08:00:00.12+08:00","data":null}`; err != nil || string(body) != want {
		t.Errorf("got  %s\nwant %s\n%v", body, want, err)
	}
}

func TestMalformed(t *testing.T) {
	for _, bad := range []string{``, `nope`, `{"type":5}`, `[]`} {
		if typ, err := envelope.TypeOf([]byte(bad)); !errors.Is(err, envelope.ErrMalformed) || typ != "" {
			t.Errorf("TypeOf %q: %q, %v", bad, typ, err)
		}
	}
	m, err := envelope.Decode[struct{ N int }]("e", []byte(`{"type":"a","data":[]}`))
	if _, ok := errors.AsType[*json.UnmarshalTypeError](err); !ok || !errors.Is(err, envelope.ErrMalformed) || m.ID != "" || m.Type != "" {
		t.Errorf("Decode: %+v, %v", m, err)
	}
	if typ, err := envelope.TypeOf([]byte(`{"data":{}}`)); err != nil || typ != "" {
		t.Errorf("no type: %q, %v", typ, err)
	}
}

// A service with a body of its own, as till's, which carries the ID.
func TestUnmarshalOwnMessage(t *testing.T) {
	type message[D any] struct {
		ID   string        `json:"id"`
		Type envelope.Type `json:"type"`
		App  string        `json:"app"`
		Data D             `json:"data"`
	}
	m, err := envelope.Unmarshal[message[struct{ Payment string }]]([]byte(`{"id":"evt_1","type":"payment.succeeded","app":"shop","data":{"payment":"p1"}}`))
	if err != nil || m.ID != "evt_1" || m.App != "shop" || m.Data.Payment != "p1" {
		t.Fatalf("%+v, %v", m, err)
	}
}

func TestDeliver(t *testing.T) {
	type data struct{ N int }
	body := []byte(`{"type":"a.b","data":{"N":7}}`)
	var got envelope.Message[data]
	failure := errors.New("try again")
	err := envelope.Deliver(t.Context(), "e1", body, func(_ context.Context, m envelope.Message[data]) error { got = m; return failure })
	if err != failure || got.ID != "e1" || got.Data.N != 7 {
		t.Fatal(got, err)
	}
	called := false
	err = envelope.Deliver(t.Context(), "e1", []byte(`{"data":[]}`), func(context.Context, envelope.Message[data]) error { called = true; return nil })
	if !errors.Is(err, envelope.ErrMalformed) || called {
		t.Fatal(err, called)
	}
	if err := envelope.Deliver[data](t.Context(), "e1", []byte(`nope`), nil); err != nil {
		t.Fatal("a nil function decodes nothing:", err)
	}
}
