// Package envelope implements the message fields shared by dove transports.
package envelope

import (
	"time"
	"uuid"
)

// Stamp fills missing publication identity and time with a UUIDv7 and UTC timestamp.
func Stamp(id string, published time.Time) (string, time.Time) {
	if published.IsZero() {
		published = time.Now().UTC()
	}
	if id == "" {
		id = uuid.NewV7().String()
	}
	return id, published
}
