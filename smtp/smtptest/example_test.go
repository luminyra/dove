package smtptest_test

import (
	"fmt"
	"testing"

	"github.com/luminyra/dove/smtp/smtptest"
)

// ExampleStart starts a fake SMTP server for a test and counts the messages
// it received. It is called from a test function, which provides the t.
func ExampleStart() {
	var t testing.TB
	s := smtptest.Start(t)
	fmt.Println(len(s.Messages()))
}
