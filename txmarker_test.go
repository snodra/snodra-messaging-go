package snodra

import (
	"context"
	"errors"
	"testing"
)

// The core's shared transaction marker: a store marks the context of its transaction, so another
// store, of any implementation, sees that a foreign transaction is active and refuses it.
func TestAStoreRefusesAnotherStoresTransaction(t *testing.T) {
	ours, theirs := NewMemoryMessageStore(), NewMemoryMessageStore()
	txctx, tx, err := theirs.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(txctx) }()
	owner, ok := TransactionOwner(txctx)
	if !ok || owner != theirs {
		t.Fatalf("the marker: %v %v", owner, ok)
	}
	// A foreign implementation's transaction, seen only through the marker.
	foreign := WithTransaction(context.Background(), "another-store")
	for _, ctx := range []context.Context{txctx, foreign} {
		if err := ours.Outbox().Append(ctx, OutboxEntry{ID: "e-1", Type: "x.Y", Payload: []byte(`{}`)}); !errors.Is(err, ErrInvalid) {
			t.Fatalf("append in a foreign transaction: %v", err)
		}
	}
}
