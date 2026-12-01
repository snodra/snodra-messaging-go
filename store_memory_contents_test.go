package snodra

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// Contents reads back what the store committed, each table in the order its records were first
// written, a transaction's records in the order it wrote them; a rolled-back write is not there,
// an update keeps its record's place, and what it returns is a copy.
func TestMemoryContentsReadBackInWriteOrder(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryMessageStore()
	if got := store.Contents(); len(got.Sagas)+len(got.SagaDispatch)+len(got.SagaDeadlines)+len(got.SagaFailures)+len(got.Processed) != 0 {
		t.Fatalf("an empty store holds %+v", got)
	}
	at := time.Unix(1_800_000_000, 0)
	// Ids whose sort order is not the write order.
	ids := []string{"s-9", "s-1", "s-5", "s-3", "s-7", "s-2", "s-8"}
	txctx, tx, err := store.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var entries []SagaDispatch
	for i, id := range ids {
		key := "k"
		entries = append(entries, SagaDispatch{ID: id + ":0", SagaID: id, Seq: int64(i), Kind: DispatchCommand,
			Type: "orders.PlaceOrder", Payload: `{"n":` + fmt.Sprint(i) + `}`, Headers: map[string]string{"h": id},
			RoutingKey: &key, CreatedAt: at})
		if err := store.Sagas().Sagas.Insert(txctx, Saga{ID: id, Type: "orders", State: "{}",
			Associations: []SagaAssociation{{Key: "orderId", Value: id}}, CreatedAt: at, UpdatedAt: at}); err != nil {
			t.Fatal(err)
		}
		if err := store.Sagas().Deadlines.Insert(txctx, SagaDeadline{ID: "d-" + id, SagaType: "orders", SagaID: id,
			Name: "timeout", DueAt: at, Status: DeadlineScheduled}); err != nil {
			t.Fatal(err)
		}
		if _, err := store.Processed().Record(txctx, ProcessedMarker{ID: ProcessorMarker(DefaultProcessor, id),
			Type: "orders.OrderPlaced", ProcessedAt: at}); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Sagas().Dispatch.Record(txctx, entries); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(txctx); err != nil {
		t.Fatal(err)
	}
	// A rolled-back write is not read back; an update keeps the record's place.
	txctx, tx, err = store.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Sagas().Sagas.Insert(txctx, Saga{ID: "s-0", Type: "orders", State: "{}", CreatedAt: at}); err != nil {
		t.Fatal(err)
	}
	_ = tx.Rollback(txctx)
	if ok, err := store.Sagas().Sagas.Update(ctx, Saga{ID: "s-9", Type: "orders", State: `{"v":1}`, Version: 1,
		CreatedAt: at, UpdatedAt: at}, 0); err != nil || !ok {
		t.Fatalf("update: %t, %v", ok, err)
	}
	if err := store.Sagas().Failures.Save(ctx, SagaFailure{ID: "orders:e-1", SagaType: "orders", EventID: "e-1",
		Headers: map[string]string{"h": "1"}}); err != nil {
		t.Fatal(err)
	}

	got := store.Contents()
	if len(got.Sagas) != len(ids) || len(got.SagaDispatch) != len(ids) || len(got.SagaDeadlines) != len(ids) ||
		len(got.Processed) != len(ids) || len(got.SagaFailures) != 1 {
		t.Fatalf("the contents: %+v", got)
	}
	for i, id := range ids {
		if got.Sagas[i].ID != id || got.SagaDispatch[i].SagaID != id || got.SagaDeadlines[i].SagaID != id ||
			got.Processed[i].ID != ProcessorMarker(DefaultProcessor, id) {
			t.Fatalf("record %d is not %s: saga %s, dispatch %s, deadline %s, marker %s", i, id,
				got.Sagas[i].ID, got.SagaDispatch[i].SagaID, got.SagaDeadlines[i].SagaID, got.Processed[i].ID)
		}
	}
	if got.Sagas[0].State != `{"v":1}` {
		t.Fatalf("the updated saga: %+v", got.Sagas[0])
	}
	if got.SagaFailures[0].ID != "orders:e-1" {
		t.Fatalf("the failure: %+v", got.SagaFailures[0])
	}

	// A copy: changing what was read changes nothing stored.
	got.Sagas[1].Associations[0].Value = "changed"
	got.SagaDispatch[1].Headers["h"] = "changed"
	*got.SagaDispatch[1].RoutingKey = "changed"
	got.SagaFailures[0].Headers["h"] = "changed"
	again := store.Contents()
	if again.Sagas[1].Associations[0].Value != ids[1] || again.SagaDispatch[1].Headers["h"] != ids[1] ||
		*again.SagaDispatch[1].RoutingKey != "k" || again.SagaFailures[0].Headers["h"] != "1" {
		t.Fatalf("Contents shares its records with the store: %+v", again)
	}
}
