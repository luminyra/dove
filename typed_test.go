package dove

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/luminyra/codec"
	"github.com/luminyra/codec/json"
	"github.com/luminyra/codec/msgpack"
	"github.com/luminyra/errs"
	"github.com/luminyra/resil"
)

func TestTypedFormats(t *testing.T) {
	type order struct{ ID string }
	reg, err := codec.NewRegistry(json.Lenient, msgpack.Codec)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []codec.Codec{json.Lenient, msgpack.Codec} {
		msg, err := Encode(c, "orders", order{"42"})
		if err != nil {
			t.Fatal(err)
		}
		if msg.Headers[HeaderContentType] != c.ContentType() || msg.Topic != "orders" {
			t.Fatal(msg)
		}
		got, err := Decode[*order](reg, msg)
		if err != nil || got.ID != "42" {
			t.Fatal(got, err)
		}
		handled := false
		h := Typed(reg, func(_ context.Context, o order, m Message) error {
			handled = o.ID == "42" && m.Topic == "orders"
			return nil
		})
		if err = h(t.Context(), msg); err != nil || !handled {
			t.Fatal(err)
		}
	}
	for _, msg := range []Message{{Headers: map[string]string{HeaderContentType: "text/plain"}}, {Payload: []byte("{")}} {
		h := Typed(reg, func(context.Context, order, Message) error { t.Fatal("invalid payload handled"); return nil })
		if err := h(t.Context(), msg); !resil.IsStop(err) {
			t.Fatal(err)
		}
	}
	if _, err := Decode[int](nil, Message{}); err == nil {
		t.Fatal("nil registry")
	}
	if _, err := Encode(nil, "orders", 1); err == nil {
		t.Fatal("nil codec")
	}
	if _, err := Encode(json.Codec, "orders", make(chan int)); err == nil {
		t.Fatal("invalid value")
	}
	v, err := Decode[order](reg, Message{Payload: []byte(`{"ID":"42","new":true}`)})
	if err != nil || v.ID != "42" {
		t.Fatal(v, err)
	}
}

// A payload that does not decode is a permanent failure that keeps the
// codec's sentinel and code, which a dead letter's dove-error-code carries.
func TestTypedMalformedPayload(t *testing.T) {
	type order struct{ ID string }
	reg, err := codec.NewRegistry(json.Lenient)
	if err != nil {
		t.Fatal(err)
	}
	h := Typed(reg, func(context.Context, order, Message) error { return nil })
	for _, payload := range []string{"{", `{"ID":42}`} {
		err := h(t.Context(), Message{Topic: "orders", Payload: []byte(payload)})
		code, _ := errs.Code.From(err)
		if !resil.IsStop(err) || !errors.Is(err, codec.ErrMalformed) || code != "CODEC_MALFORMED" {
			t.Fatalf("%s: %v (%s)", payload, err, code)
		}
	}
}

func TestEventHandler(t *testing.T) {
	malformed, failure := errors.New("malformed"), errors.New("try again")
	for _, tc := range []struct {
		err       error
		permanent bool
	}{{nil, false}, {failure, false}, {fmt.Errorf("shop: %w", malformed), true}} {
		h := EventHandler(func(_ context.Context, id string, body []byte) error {
			if id != "evt_1" || string(body) != "{}" {
				t.Errorf("%s %s", id, body)
			}
			return tc.err
		}, malformed)
		if err := h(t.Context(), Message{ID: "evt_1", Payload: []byte("{}")}); !errors.Is(err, tc.err) || resil.IsStop(err) != tc.permanent {
			t.Errorf("%v: %v", tc.err, err)
		}
	}
}

func TestHandlerMetadata(t *testing.T) {
	if got := LogAttrs(t.Context()); got != nil {
		t.Fatal(got)
	}
	ctx := (&Consumer{sourceInfo: SourceInfo{Group: "payments"}}).handlerContext(t.Context(), "orders", "42", 3)
	a := LogAttrs(ctx)
	if len(a) != 4 || a[0].Value.String() != "orders" || a[1].Value.String() != "42" || a[2].Value.Int64() != 3 || a[3].Value.String() != "payments" {
		t.Fatal(a)
	}
	a[0] = a[1]
	if LogAttrs(ctx)[0].Key != "topic" {
		t.Fatal("mutated context")
	}
	err := unsupported("delay")
	code, _ := errs.Code.From(err)
	feature, _ := Feature.From(err)
	if !errors.Is(err, errors.ErrUnsupported) || !errors.Is(err, ErrUnsupported) || code != "DOVE_UNSUPPORTED" || feature != "delay" {
		t.Fatal(err, code, feature)
	}
	// Sentinels carry no stack of the package's initialization; an error
	// wrapping one records where it was returned.
	for _, sentinel := range []error{ErrUnsupported, ErrInFlight} {
		if e, ok := errs.From(sentinel); !ok || !e.Time().IsZero() || strings.Contains(fmt.Sprintf("%+v", sentinel), "init") {
			t.Fatalf("%+v", sentinel)
		}
	}
	e, _ := errs.From(err)
	var frames []string
	for f := range e.Stack() {
		frames = append(frames, f.Function)
	}
	if e.Time().IsZero() || !strings.HasSuffix(frames[0], "dove.unsupported") || ErrUnsupported.Error() != "dove: unsupported operation" {
		t.Fatalf("%+v", err)
	}
}
