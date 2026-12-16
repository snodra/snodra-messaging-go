package snodratest

import (
	"os"
	"slices"
	"strings"
	"testing"
)

// rustMessageStoreGoChecks is a literal copy of every store check in the Rust
// message-store conformance kit's run_store_conformance (snodra-messaging-rs,
// src/store/conformance.rs), pinned on 2026-11-28 (the two checks an_expired_dead_letter_does_not_block_its_key and
// an_empty_claim_owner_is_refused added on 2026-12-16), in the Rust order: delete_markers (level 3, the
// Rust list places it among the level-2 checks), the eight level-3 checks and the twelve level-4
// checks at the end. The Rust
// list is authoritative; when it changes, this copy and store_checks.txt change with it.
var rustMessageStoreGoChecks = []string{
	"appended_entry_is_claimed_in_created_seq_order",
	"outbox_rejects_a_payload_that_is_not_a_json_object",
	"pending_counts_entries_neither_sent_nor_failed",
	"rolled_back_transaction_leaves_no_outbox_entry",
	"rolled_back_handler_leaves_no_processed_marker",
	"processed_marker_records_once",
	"delete_markers_removes_only_the_range",
	"concurrent_relays_publish_each_entry_once",
	"expired_lease_is_reclaimed",
	"purge_removes_only_sent_before",
	"dead_letters_sequence_per_key",
	"an_expired_dead_letter_does_not_block_its_key",
	"dead_letter_parked_inside_rolled_back_transaction_is_kept",
	"dead_letter_deleted_in_a_transaction_goes_with_it",
	"control_lock_is_exclusive_until_lease_expires",
	"pause_state_round_trips",
	"replay_ranges_round_trip",
	"processor_control_write_inside_rolled_back_transaction_is_kept",
	"external_call_idempotency_returns_first_result",
	"saga_ports_round_trip",
	"two_transactions_starting_one_saga_key_leave_one_live_saga",
	"two_transactions_updating_one_saga_version_commit_once",
	"saga_dispatch_store_refuses_an_event_the_outbox_would_refuse",
	"an_empty_claim_owner_is_refused",
	"due_deadline_is_claimed_once_until_its_lease_passes",
	"an_empty_deadline_correlation_id_reads_as_absent",
	"two_schedulers_claim_each_due_deadline_once",
	"dispatch_hands_out_each_saga_in_seq_order",
	"two_relays_never_hold_one_saga_lease",
	"concurrent_notice_claims_return_each_notice_once",
}

// TestStoreChecksTxtMatchesTheRustKit pins the checked-in message-store list to the Rust kit's
// level-2, level-3 and level-4 checks.
func TestStoreChecksTxtMatchesTheRustKit(t *testing.T) {
	data, err := os.ReadFile("store_checks.txt")
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Fields(string(data))
	if !slices.Equal(got, rustMessageStoreGoChecks) {
		t.Fatalf("store_checks.txt has %v, want the Rust kit's level-2, level-3 and level-4 checks %v", got, rustMessageStoreGoChecks)
	}
	if ids := StoreCheckIDs(); !slices.Equal(ids, rustMessageStoreGoChecks) {
		t.Fatalf("the kit runs %v, want the Rust kit's level-2, level-3 and level-4 checks %v", ids, rustMessageStoreGoChecks)
	}
	if len(rustMessageStoreGoChecks) != 30 {
		t.Fatalf("the store kit has %d checks, want 30 (9 level-2, 9 level-3 and 12 level-4)", len(rustMessageStoreGoChecks))
	}
}
