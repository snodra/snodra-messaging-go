package snodra

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// The test kit's reads of the in-memory store: each table in the order its records were first
// written, a transaction's records in the order it wrote them; a rolled-back write is not there,
// an update keeps its record's place, the dispatch entries are read from a mark, the deadlines by
// due time, and what is read is a copy.
func TestMemoryReadsBackInWriteOrder(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryMessageStore()
	if live, total := store.liveSagas(); len(live) != 0 || total != 0 || len(store.dispatchSince(0)) != 0 ||
		len(store.scheduledDeadlines()) != 0 || len(store.processedIDs()) != 0 || store.writeMark() != 0 {
		t.Fatal("an empty store reads something back")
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
		// Every deadline due at the same instant but the last, due first.
		due := at
		if i == len(ids)-1 {
			due = at.Add(-time.Minute)
		}
		if err := store.Sagas().Deadlines.Insert(txctx, SagaDeadline{ID: "d-" + id, SagaType: "orders", SagaID: id,
			Name: "timeout", DueAt: due, Status: DeadlineScheduled}); err != nil {
			t.Fatal(err)
		}
		if _, err := store.Processed().Record(txctx, ProcessedMarker{ID: ProcessorMarker(DefaultProcessor, id),
			Type: "orders.OrderPlaced", ProcessedAt: at}); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Sagas().Dispatch.Record(txctx, entries[:3]); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(txctx); err != nil {
		t.Fatal(err)
	}
	mark := store.writeMark()
	if err := store.Sagas().Dispatch.Record(ctx, entries[3:]); err != nil {
		t.Fatal(err)
	}
	// A rolled-back write is not read back; an update keeps the record's place; an ended saga
	// counts but is not live; a fired deadline is not scheduled.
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
	if ok, err := store.Sagas().Sagas.Update(ctx, Saga{ID: "s-8", Type: "orders", State: "{}", Version: 1, Ended: true,
		CreatedAt: at, UpdatedAt: at}, 0); err != nil || !ok {
		t.Fatalf("end: %t, %v", ok, err)
	}
	if ok, err := store.Sagas().Deadlines.MarkFired(ctx, "d-s-1", at); err != nil || !ok {
		t.Fatalf("fire: %t, %v", ok, err)
	}

	live, total := store.liveSagas()
	is(t, total, len(ids))
	is(t, len(live), len(ids)-1)
	for i, id := range ids[:len(ids)-1] {
		is(t, live[i].ID, id)
	}
	is(t, live[0].State, `{"v":1}`)
	all := store.dispatchSince(0)
	is(t, len(all), len(ids))
	for i, id := range ids {
		is(t, all[i].SagaID, id)
	}
	later := store.dispatchSince(mark)
	if len(later) != len(ids)-3 || later[0].SagaID != ids[3] {
		t.Fatalf("the entries after the mark: %+v", later)
	}
	scheduled := store.scheduledDeadlines()
	want := []string{"s-8", "s-9", "s-5", "s-3", "s-7", "s-2"} // the earliest due, then the rest in write order
	is(t, len(scheduled), len(want))
	for i, id := range want {
		is(t, scheduled[i].SagaID, id)
	}
	markers := store.processedIDs()
	is(t, len(markers), len(ids))
	for i, id := range ids {
		is(t, markers[i], ProcessorMarker(DefaultProcessor, id))
	}

	// A copy: changing what was read changes nothing stored.
	live[1].Associations[0].Value = "changed"
	all[1].Headers["h"] = "changed"
	*all[1].RoutingKey = "changed"
	live, _ = store.liveSagas()
	all = store.dispatchSince(0)
	if live[1].Associations[0].Value != ids[1] || all[1].Headers["h"] != ids[1] || *all[1].RoutingKey != "k" {
		t.Fatal("the reads share their records with the store")
	}
}
