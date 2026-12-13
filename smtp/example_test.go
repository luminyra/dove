package smtp_test

import (
	"fmt"

	"github.com/luminyra/dove/smtp"
)

func ExampleMessage() {
	msg, err := smtp.Message("shop.email", smtp.Mail{
		To: "Ada@Example.com", Subject: "Your order shipped", Text: "It is on its way.",
	})
	if err != nil {
		panic(err)
	}
	fmt.Println(msg.Topic, msg.Key)
	fmt.Println(string(msg.Payload))
	// Output:
	// shop.email ada@example.com
	// {"to":"Ada@Example.com","subject":"Your order shipped","text":"It is on its way."}
}
