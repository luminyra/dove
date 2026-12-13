package outbox_test

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/luminyra/dove"
	"github.com/luminyra/dove/outbox"
	_ "modernc.org/sqlite"
)

func ExampleCompleteTx() {
	ctx := context.Background()
	check := func(err error) {
		if err != nil {
			panic(err)
		}
	}
	db, err := sql.Open("sqlite", ":memory:")
	check(err)
	defer db.Close()
	db.SetMaxOpenConns(1)
	box, err := outbox.New(db, outbox.Config{Dialect: outbox.SQLite})
	check(err)
	for _, stmt := range box.Schema() {
		_, err = db.ExecContext(ctx, stmt)
		check(err)
	}
	_, err = db.ExecContext(ctx, "CREATE TABLE payments(order_id TEXT PRIMARY KEY)")
	check(err)

	handle := dove.Dedup(outbox.DedupStore(box), dove.DedupConfig{Group: "payments"})(func(ctx context.Context, m dove.Message) error {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if _, err := tx.ExecContext(ctx, "INSERT INTO payments VALUES (?)", m.Key); err != nil {
			return err
		}
		if err := box.Publisher(tx).Publish(ctx, dove.Message{Topic: "payments.received", Key: m.Key}); err != nil {
			return err
		}
		// The empty key selects the message being handled.
		if err := outbox.CompleteTx(ctx, tx, ""); err != nil {
			return err
		}
		return tx.Commit()
	})
	m := dove.Message{ID: "created-42", Key: "42"}
	check(handle(ctx, m))
	check(handle(ctx, m))
	var payments, staged int
	check(db.QueryRow("SELECT count(*) FROM payments").Scan(&payments))
	check(db.QueryRow("SELECT count(*) FROM dove_outbox").Scan(&staged))
	fmt.Println(payments, staged)
	// Output: 1 1
}
