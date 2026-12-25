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
		{envelope.Subject("ward.events", "0193a4c2-7d1e-7c3a-9b1f-2a3b4c5d6e7f", "user.deleted"), "ward.events.0193a4c2-7d1e-7c3a-9b1f-2a3b4c5d6e7f.user.deleted"},
		{envelope.Subject("s", "", "a.b"), "s._.a.b"},
		{envelope.Subject("s", "_", "a.b"), "s.%5F.a.b"},
		{envelope.Subject("s", "a_-", "a.b"), "s.a_-.a.b"},
		{envelope.Subject("s", "acme.eu", "a.b"), "s.acme%2Eeu.a.b"},
		{envelope.Subject("s", "acme%2Eeu", "a.b"), "s.acme%252Eeu.a.b"},
		{envelope.Subject("s", "* >\t", "a.b"), "s.%2A%20%3E%09.a.b"},
		{envelope.Subject("s", "é", "a.b"), "s.%C3%A9.a.b"},
		{envelope.Subjects("s", ">"), "s.%3E.>"},
		{envelope.Filter("ward.events", "", "user.>"), "ward.events.*.user.>"},
		{envelope.Filter("ward.events", "", "*.deleted"), "ward.events.*.*.deleted"},
		{envelope.Filter("ward.events", "*", "user.deleted"), "ward.events.%2A.user.deleted"},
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
	if typ, err := envelope.TypeOf([]byte(`{"data":{}}`)); !errors.Is(err, envelope.ErrMalformed) || typ != "" {
		t.Errorf("no type: %q, %v", typ, err)
	}
}

func TestHeadOf(t *testing.T) {
	at := time.Date(2026, 12, 25, 8, 0, 0, 0, time.UTC)
	for body, want := range map[string]envelope.Head{
		`{"type":"user.deleted","timestamp":"2026-12-25T08:00:00Z","data":{"appId":"app","userId":"u","user":{}}}`: {Type: "user.deleted", Timestamp: at, AppID: "app", UserID: "u"},
		`{"type":"flag.killed","timestamp":"2026-12-25T08:00:00Z","data":{"appId":"app"}}`:                         {Type: "flag.killed", Timestamp: at, AppID: "app"},
		`{"type":"a.b","timestamp":"2026-12-25T08:00:00Z","data":null}`:                                            {Type: "a.b", Timestamp: at},
	} {
		if got, err := envelope.HeadOf([]byte(body)); err != nil || got != want {
			t.Errorf("%s: %+v, %v", body, got, err)
		}
	}
	for _, bad := range []string{``, `[]`, `{"data":{"appId":"app"}}`, `{"type":"a","data":[]}`, `{"type":"a","data":{"appId":5}}`} {
		if got, err := envelope.HeadOf([]byte(bad)); !errors.Is(err, envelope.ErrMalformed) || got != (envelope.Head{}) {
			t.Errorf("%s: %+v, %v", bad, got, err)
		}
	}
}

func TestForApp(t *testing.T) {
	body := []byte(`{"type":"a.b","data":{"appId":"shop"}}`)
	for app, ok := range map[string]bool{"shop": true, "": true, "other": false} {
		if err := envelope.ForApp(body, app); (err == nil) != ok || err != nil && !errors.Is(err, envelope.ErrMalformed) {
			t.Errorf("for %q: %v", app, err)
		}
	}
	for _, bad := range []string{`{"type":"a.b","data":{}}`, `nope`} {
		if err := envelope.ForApp([]byte(bad), "shop"); !errors.Is(err, envelope.ErrMalformed) {
			t.Errorf("%s: %v", bad, err)
		}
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
