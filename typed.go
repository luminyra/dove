package dove

import (
	"context"
	"errors"
	"fmt"
	"reflect"

	"github.com/luminyra/codec"
)

// HeaderContentType is the message header that identifies its payload codec.
const HeaderContentType = "content-type"

// Encode encodes v and sets the message's content type.
func Encode[T any](c codec.Codec, topic string, v T) (Message, error) {
	if c == nil {
		return Message{}, errors.New("dove: missing payload codec")
	}
	payload, err := c.Marshal(v)
	if err != nil {
		return Message{}, err
	}
	return Message{Topic: topic, Payload: payload, Headers: map[string]string{HeaderContentType: c.ContentType()}}, nil
}

// Decode selects a codec by content type, using the registry default when absent.
func Decode[T any](r *codec.Registry, msg Message) (T, error) {
	var v T
	if r == nil {
		return v, errors.New("dove: missing payload registry")
	}
	c := r.Default()
	if typ, present := msg.Headers[HeaderContentType]; present {
		var ok bool
		c, ok = r.Lookup(typ)
		if !ok {
			return v, fmt.Errorf("dove: unregistered content type %q", typ)
		}
	}
	if c == nil {
		return v, errors.New("dove: registry has no default codec")
	}
	var dst any = &v
	if t := reflect.TypeFor[T](); t.Kind() == reflect.Pointer {
		reflect.ValueOf(&v).Elem().Set(reflect.New(t.Elem()))
		dst = v
	}
	if err := c.Unmarshal(msg.Payload, dst); err != nil {
		var zero T
		return zero, err
	}
	return v, nil
}

// Typed decodes each payload before calling h. Invalid payloads are permanent
// failures: a payload that does not decode matches codec.ErrMalformed, and a
// target type that the codec cannot decode matches codec.ErrUnsupportedType,
// whose codes a dead letter's dove-error-code header carries.
func Typed[T any](r *codec.Registry, h func(context.Context, T, Message) error) Handler {
	return func(ctx context.Context, msg Message) error {
		value, err := Decode[T](r, msg)
		if err != nil {
			return Permanent(err)
		}
		return h(ctx, value, msg)
	}
}

// EventHandler returns a Handler that passes the ID and payload of each
// message to handle, a function that a webhook receiver of the same events
// can share. An error matching malformed, the sentinel of a body that does
// not decode, such as that of the dove/envelope module, is marked Permanent;
// others are retried.
func EventHandler(handle func(ctx context.Context, id string, body []byte) error, malformed error) Handler {
	return func(ctx context.Context, msg Message) error {
		err := handle(ctx, msg.ID, msg.Payload)
		if errors.Is(err, malformed) {
			return Permanent(err)
		}
		return err
	}
}
