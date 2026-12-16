package sql

import (
	"context"
	"fmt"
	"time"
)

// Background runs the retention purge every PurgeInterval until ctx is done. A negative interval
// turns it off and it waits for ctx, as the lifecycle's background work lives as long as the app.
func (s *Store) Background(ctx context.Context) error {
	interval := s.settings.PurgeInterval
	if interval < 0 {
		<-ctx.Done()
		return nil
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			purgeCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			_, _ = s.purgeExpired(purgeCtx)
			cancel()
		}
	}
}

// purgeExpired deletes what the retentions let go and the expired leases, in batches, each batch
// in a transaction of its own; how many rows went. Unsent outbox entries, live sagas, scheduled
// deadlines and fresh rows are never deleted.
func (s *Store) purgeExpired(ctx context.Context) (int64, error) {
	now := millis(s.now())
	before := func(retention time.Duration) time.Time { return now.Add(-retention) }
	total := int64(0)
	for _, step := range []struct {
		table     string
		key       string
		condition string
		bound     time.Time
	}{
		{"snodra_outbox", "id", "sent_at < ?", before(s.settings.OutboxRetention)},
		{"snodra_processed_events", "id_hash", "processed_at < ?", before(s.settings.IdempotencyRetention)},
		{"snodra_external_calls", "id_hash", "updated_at < ?", before(s.settings.ExternalCallsRetention)},
		{"snodra_sagas", "id", "ended = TRUE AND ended_at < ?", before(s.settings.SagasEndedRetention)},
		{"snodra_saga_dispatch", "id", "dispatched_at < ?", before(s.settings.SagasDispatchRetention)},
		{"snodra_saga_dispatch", "id", "failed_at < ?", before(s.settings.SagasFailedRetention)},
		{"snodra_saga_dispatch_leases", "saga_id", "lease_until < ?", now},
		{"snodra_deadlines", "id", "finished_at < ?", before(s.settings.DeadlinesRetention)},
		{"snodra_saga_failures", "id_hash", "last_failed_at < ?", before(s.settings.SagasFailedRetention)},
		{"snodra_dead_letters", "id", "expire_at <= ?", now},
	} {
		purged, err := s.purgeTable(ctx, step.table, step.key, step.condition, step.bound)
		if err != nil {
			return total, err
		}
		total += purged
	}
	return total, nil
}

// purgeTable deletes the rows of table whose key matches condition (one parameter, before),
// purgeBatch at a time, each batch in a transaction of its own; how many.
func (s *Store) purgeTable(ctx context.Context, table, key, condition string, before time.Time) (int64, error) {
	query := s.bind(purgeQuery(s.driver, table, key, condition))
	total := int64(0)
	for {
		tx, err := s.beginOwn(ctx)
		if err != nil {
			return total, err
		}
		args := []any{before}
		if s.driver == PostgreSQL {
			args = append(args, before) // the condition again, outside the subquery
		}
		result, err := tx.ExecContext(ctx, query, args...)
		if err != nil {
			_ = tx.Rollback()
			return total, storeError(err)
		}
		affected, err := result.RowsAffected()
		if err != nil {
			_ = tx.Rollback()
			return total, storeError(err)
		}
		if err := tx.Commit(); err != nil {
			return total, storeError(err)
		}
		total += affected
		if affected < purgeBatch {
			return total, nil
		}
	}
}

// purgeQuery is one batch of a purge: it deletes a row only if it still matches condition (one
// parameter) at the moment of the delete. On PostgreSQL the batch is chosen by a subquery, so the
// condition is repeated outside it (a row updated after the subquery chose it is kept); MySQL's
// DELETE ... WHERE condition LIMIT n has it already.
func purgeQuery(dialect Dialect, table, key, condition string) string {
	if dialect == PostgreSQL {
		return fmt.Sprintf("DELETE FROM %s WHERE %s IN (SELECT %s FROM %s WHERE %s LIMIT %d) AND %s",
			table, key, key, table, condition, purgeBatch, condition)
	}
	return fmt.Sprintf("DELETE FROM %s WHERE %s LIMIT %d", table, condition, purgeBatch)
}
