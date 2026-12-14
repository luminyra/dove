package dovetest_test

import (
	"testing"

	"github.com/luminyra/dove"
	"github.com/luminyra/dove/dovetest"
)

// ExampleRun checks a broker against the contract. It is called from a test
// function, which provides the *testing.T.
func ExampleRun() {
	var t *testing.T
	dovetest.Run(t, dovetest.Features{Persistent: true}, func(t *testing.T) dove.Broker {
		return dove.NewMemory()
	})
}
