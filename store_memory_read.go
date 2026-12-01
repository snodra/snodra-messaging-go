package snodra

import "sort"

// The in-memory store's narrow reads for the test kit (seam.go): what the saga fixture and the
// in-memory service read back, each a copy, without copying the rest of the store.

// writeMark is the count of the store's committed writes: the records first written later have a
// higher one (dispatchSince).
func (s *MemoryMessageStore) writeMark() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.data.version
}

// dispatchSince is the saga dispatch entries first written after mark, in write order (a
// transaction's in the order it wrote them).
func (s *MemoryMessageStore) dispatchSince(mark uint64) []SagaDispatch {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.initLocked()
	out := s.data.dispatch.orderedWhere(func(row *memoryTableRow[SagaDispatch]) bool { return row.created > mark })
	for i := range out {
		out[i] = copyDispatch(out[i])
	}
	return out
}

// scheduledDeadlines is the SCHEDULED deadlines by due time, then in the order they were written.
func (s *MemoryMessageStore) scheduledDeadlines() []SagaDeadline {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.initLocked()
	out := s.data.deadlines.orderedWhere(func(row *memoryTableRow[SagaDeadline]) bool {
		return row.value.Status == DeadlineScheduled
	})
	sort.SliceStable(out, func(i, j int) bool { return out[i].DueAt.Before(out[j].DueAt) })
	for i := range out {
		out[i] = copyDeadline(out[i])
	}
	return out
}

// liveSagas is the live saga instances in the order they were created, and how many instances
// there are, ended ones included.
func (s *MemoryMessageStore) liveSagas() (live []Saga, total int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.initLocked()
	live = s.data.sagas.orderedWhere(func(row *memoryTableRow[Saga]) bool { return !row.value.Ended })
	for i := range live {
		live[i] = copySaga(live[i])
	}
	return live, len(s.data.sagas.rows)
}

// processedIDs is the ids of the committed processed-event markers, in the order they were
// written.
func (s *MemoryMessageStore) processedIDs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.initLocked()
	markers := s.data.processed.orderedWhere(func(*memoryTableRow[ProcessedMarker]) bool { return true })
	ids := make([]string, len(markers))
	for i, marker := range markers {
		ids[i] = marker.ID
	}
	return ids
}
