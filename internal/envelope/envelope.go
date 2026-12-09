// Package envelope implements the message fields shared by dove transports.
package envelope

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"time"
)

// Stamp fills missing publication identity and time with a UUIDv7 and UTC timestamp.
func Stamp(id string, published time.Time) (string, time.Time) {
	now := time.Now().UTC()
	if published.IsZero() {
		published = now
	}
	if id == "" {
		var raw [16]byte
		rand.Read(raw[:])
		var stamp [8]byte
		binary.BigEndian.PutUint64(stamp[:], uint64(now.UnixMilli()))
		copy(raw[:6], stamp[2:])
		raw[6] = raw[6]&0x0f | 0x70
		raw[8] = raw[8]&0x3f | 0x80
		id = fmt.Sprintf("%x-%x-%x-%x-%x", raw[:4], raw[4:6], raw[6:8], raw[8:10], raw[10:])
	}
	return id, published
}
