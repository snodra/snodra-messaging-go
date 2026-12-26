package snodratest

import (
	"context"
	"fmt"
	"testing"
	"time"

	snodra "github.com/snodra/snodra-messaging-go"
	"github.com/snodra/snodra-messaging-go/internal/fakehub"
	"github.com/snodra/snodra-messaging-go/internal/hubpb"
)

// Hub is an in-process hub for tests: a gRPC hub on a free loopback port that routes commands and
// queries between the apps connected to it, as the hub does, so a test runs two or more services
// against each other without a container. Point each app at it with
// snodra.HubAddress(hub.Address()).
//
// It registers instances as the hub does: one stream per instance id (a newer one replaces the
// older), a type owned by another service refused with ALREADY_EXISTS, and, its catalogue on, a
// contract required for every handled type (the library declares them). It routes unary commands
// and queries round-robin over the instances that list the type, through their permits and
// queues, and scatter-gather, streaming and subscription queries as the protocol describes them
// (https://snodra.damoreira.com/docs/library-authors/protocol/). A type nobody serves is
// NO_HANDLER; a request without an answer is TIMEOUT after the effective timeout (5 s unless the
// request names one, at most 60 s); a handler that leaves fails what it held with
// HANDLER_DISCONNECTED. Routing keys are not hashed (a keyed command goes round-robin like any
// other); there is no access control, no eviction on missed heartbeats and no owner grace period.
// [Hub.Control] sends a processor control request to one instance, [Hub.Notify] a hub notice.
//
// The hub stops when the test ends (t.Cleanup): the apps connected to it lose their streams.
type Hub struct {
	r *fakehub.Router
}

// NewHub starts an in-process hub on 127.0.0.1 and stops it when the test ends.
func NewHub(t testing.TB) *Hub {
	t.Helper()
	return &Hub{r: fakehub.StartRouter(t)}
}

// Address is the hub's "host:port", for snodra.HubAddress.
func (h *Hub) Address() string { return h.r.Addr() }

// Registered is the instance id of every instance registered now, sorted.
func (h *Hub) Registered() []string { return h.r.Registered() }

// Control sends request to the instance instanceID and returns its answer. It waits at most the
// hub's control timeout (10 s, a ControlResetExecute 120 s), or until ctx ends. An empty
// ControlID is given a fresh one, which the response carries. It fails when the instance is not
// connected, leaves before it answers or does not answer in time; a refusal is an answer
// (ControlResponse.Result is ControlRefused).
func (h *Hub) Control(ctx context.Context, instanceID string, request ControlRequest) (ControlResponse, error) {
	req, err := request.wire()
	if err != nil {
		return ControlResponse{}, err
	}
	reply, err := h.r.Control(ctx, instanceID, req)
	if err != nil {
		return ControlResponse{}, fmt.Errorf("snodratest: control: %w", err)
	}
	return responseOf(reply), nil
}

// Notify sends n to the instance instanceID, as a hub with the snodra-catalog add-on does when a
// contract the instance uses is deprecated or incompatible (see snodra.OnNotice); the hub sends
// none by itself. n.HubID is ignored (the instance names this hub), a zero n.RetireAt is no
// retirement date and snodra.NoticeUnknown is sent as NOTICE_KIND_UNSPECIFIED. It fails when the
// instance is not connected.
func (h *Hub) Notify(instanceID string, n snodra.Notice) error {
	wire := &hubpb.Notice{
		Type:            n.Type,
		PayloadVersion:  n.PayloadVersion,
		ResponseVersion: n.ResponseVersion,
		Event:           n.Event,
		Message:         n.Message,
	}
	switch n.Kind {
	case snodra.NoticeDeprecated:
		wire.Kind = hubpb.NoticeKind_NOTICE_KIND_DEPRECATED
	case snodra.NoticeIncompatible:
		wire.Kind = hubpb.NoticeKind_NOTICE_KIND_INCOMPATIBLE
	}
	if !n.RetireAt.IsZero() {
		wire.RetireAtMs = n.RetireAt.UnixMilli()
	}
	if err := h.r.Notify(instanceID, wire); err != nil {
		return fmt.Errorf("snodratest: notify: %w", err)
	}
	return nil
}

// ControlAction is what a [ControlRequest] asks of a processor.
type ControlAction int

// The control actions. See https://snodra.damoreira.com/docs/library-authors/protocol/ (Processor
// control).
const (
	ControlPause ControlAction = iota + 1
	ControlResume
	ControlResetPrepare
	ControlResetExecute
	ControlResetFinish
	ControlDeadLetterList
	ControlDeadLetterRetry
	ControlDeadLetterRetryAll
	ControlDeadLetterDiscard
)

// ControlRequest is one processor control request: an action on the processor Processor of an
// instance, with the fields that action reads.
type ControlRequest struct {
	// ControlID identifies the request; empty is given a fresh one.
	ControlID string
	Processor string
	Action    ControlAction
	// OperationID is the reset operation (ControlResetPrepare, ControlResetExecute,
	// ControlResetFinish).
	OperationID string
	// Lease is how long a ControlResetPrepare holds the lock.
	Lease time.Duration
	// Target is where a ControlResetExecute moves the positions: snodra.ResetEarliest,
	// snodra.ResetLatest, snodra.ResetTimestamp or snodra.ResetPositions.
	Target snodra.ResetTarget
	// Aborted is a ControlResetFinish of an aborted operation.
	Aborted bool
	// Limit is how many letters a ControlDeadLetterList lists (1 to 100).
	Limit uint32
	// LetterID is the letter of a ControlDeadLetterRetry or a ControlDeadLetterDiscard.
	LetterID string
}

// ControlResult is the kind of a [ControlResponse].
type ControlResult int

// The kinds of answer.
const (
	// ControlOK answers a pause, a resume, a reset's prepare and finish and a discard; Detail says more.
	ControlOK ControlResult = iota + 1
	// ControlRefused: the instance would not or could not act; Refusal and Message say why.
	ControlRefused
	// ControlReset answers a reset's execute: Ranges, MarkersDeleted, ResetHandlers.
	ControlReset
	// ControlDeadLetters answers a list: DeadLetters and DeadLetterTotal.
	ControlDeadLetters
	// ControlRetried answers a retry: RetryResult and Detail.
	ControlRetried
	// ControlRetriedAll answers a retry of every letter: Retried, Failed, Blocked, Skipped.
	ControlRetriedAll
)

// ControlRefusal is why an instance refused a control request.
type ControlRefusal int

// The refusals, as the protocol names them.
const (
	RefusalUnspecified ControlRefusal = iota
	RefusalUnknownProcessor
	RefusalLocked
	RefusalNotPrepared
	RefusalSubscribersActive
	RefusalResetHandlerFailed
	RefusalInvalid
	RefusalFailed
	RefusalNotFound
	RefusalUnsupported
)

// ControlResponse is an instance's answer to a [ControlRequest]; Result says which fields are set.
type ControlResponse struct {
	ControlID string
	Result    ControlResult
	// Detail is the text of ControlOK, or the detail of ControlRetried.
	Detail string
	// Refusal and Message are the code and the text of ControlRefused.
	Refusal ControlRefusal
	Message string
	// Ranges, MarkersDeleted and ResetHandlers are the outcome of ControlReset.
	Ranges         []ControlReplayRange
	MarkersDeleted uint64
	ResetHandlers  uint32
	// DeadLetters and DeadLetterTotal are the page of ControlDeadLetters.
	DeadLetters     []ControlDeadLetter
	DeadLetterTotal uint64
	// RetryResult is the outcome of ControlRetried: Retried, Duplicate, Failed, Blocked, Skipped,
	// NotRetriable or NotFound.
	RetryResult string
	// Retried, Failed, Blocked and Skipped count the letters of ControlRetriedAll.
	Retried, Failed, Blocked, Skipped uint64
}

// ControlReplayRange is one segment that a reset replays: its records at a position From <=
// position < Until.
type ControlReplayRange struct {
	Segment, From, Until string
}

// ControlDeadLetter is one dead letter of a ControlDeadLetters page, without its payload or
// headers.
type ControlDeadLetter struct {
	ID, Processor, Source, Segment, Position, Key, EventID, EventType string
	// Reason is HANDLER_FAILED, SEQUENCED or INVALID.
	Reason                      string
	ErrorType, ErrorMessage     string
	BlockedBy                   string
	Attempts                    uint32
	ParkedAtMs, LastAttemptAtMs int64
}

func (r ControlRequest) wire() (*hubpb.ControlRequest, error) {
	req := &hubpb.ControlRequest{ControlId: r.ControlID, Processor: r.Processor}
	switch r.Action {
	case ControlPause:
		req.Action = &hubpb.ControlRequest_Pause{Pause: &hubpb.ProcessorPause{}}
	case ControlResume:
		req.Action = &hubpb.ControlRequest_Resume{Resume: &hubpb.ProcessorResume{}}
	case ControlResetPrepare:
		req.Action = &hubpb.ControlRequest_ResetPrepare{ResetPrepare: &hubpb.ResetPrepare{
			OperationId: r.OperationID, LeaseMs: r.Lease.Milliseconds(),
		}}
	case ControlResetExecute:
		target, err := targetOf(r.Target)
		if err != nil {
			return nil, err
		}
		req.Action = &hubpb.ControlRequest_ResetExecute{ResetExecute: &hubpb.ResetExecute{OperationId: r.OperationID, Target: target}}
	case ControlResetFinish:
		req.Action = &hubpb.ControlRequest_ResetFinish{ResetFinish: &hubpb.ResetFinish{OperationId: r.OperationID, Aborted: r.Aborted}}
	case ControlDeadLetterList:
		req.Action = &hubpb.ControlRequest_DeadLetterList{DeadLetterList: &hubpb.DeadLetterList{Limit: r.Limit}}
	case ControlDeadLetterRetry:
		req.Action = &hubpb.ControlRequest_DeadLetterRetry{DeadLetterRetry: &hubpb.DeadLetterRetry{LetterId: r.LetterID}}
	case ControlDeadLetterRetryAll:
		req.Action = &hubpb.ControlRequest_DeadLetterRetryAll{DeadLetterRetryAll: &hubpb.DeadLetterRetryAll{}}
	case ControlDeadLetterDiscard:
		req.Action = &hubpb.ControlRequest_DeadLetterDiscard{DeadLetterDiscard: &hubpb.DeadLetterDiscard{LetterId: r.LetterID}}
	default:
		return nil, fmt.Errorf("snodratest: control: unknown action %d", r.Action)
	}
	return req, nil
}

func targetOf(t snodra.ResetTarget) (*hubpb.ResetTarget, error) {
	switch to := t.(type) {
	case snodra.ResetEarliest:
		return &hubpb.ResetTarget{To: &hubpb.ResetTarget_Earliest{Earliest: true}}, nil
	case snodra.ResetLatest:
		return &hubpb.ResetTarget{To: &hubpb.ResetTarget_Latest{Latest: true}}, nil
	case snodra.ResetTimestamp:
		return &hubpb.ResetTarget{To: &hubpb.ResetTarget_TimestampMs{TimestampMs: to.TimestampMs}}, nil
	case snodra.ResetPositions:
		positions := make([]*hubpb.SegmentPosition, len(to.Positions))
		for i, p := range to.Positions {
			positions[i] = &hubpb.SegmentPosition{Segment: p.Segment, Position: p.Position}
		}
		return &hubpb.ResetTarget{To: &hubpb.ResetTarget_Positions{Positions: &hubpb.SegmentPositions{Positions: positions}}}, nil
	case nil:
		return nil, nil // the instance refuses a reset without a target
	default:
		return nil, fmt.Errorf("snodratest: control: unknown reset target %T", t)
	}
}

func responseOf(reply *hubpb.ControlReply) ControlResponse {
	out := ControlResponse{ControlID: reply.GetControlId()}
	switch r := reply.GetResult().(type) {
	case *hubpb.ControlReply_Ok:
		out.Result, out.Detail = ControlOK, r.Ok.GetDetail()
	case *hubpb.ControlReply_Refused:
		out.Result, out.Refusal, out.Message = ControlRefused, ControlRefusal(r.Refused.GetCode()), r.Refused.GetMessage()
	case *hubpb.ControlReply_Reset_:
		out.Result = ControlReset
		out.MarkersDeleted, out.ResetHandlers = r.Reset_.GetMarkersDeleted(), r.Reset_.GetResetHandlers()
		for _, rg := range r.Reset_.GetRanges() {
			out.Ranges = append(out.Ranges, ControlReplayRange{Segment: rg.GetSegment(), From: rg.GetFrom(), Until: rg.GetUntil()})
		}
	case *hubpb.ControlReply_DeadLetters:
		out.Result, out.DeadLetterTotal = ControlDeadLetters, r.DeadLetters.GetTotal()
		for _, l := range r.DeadLetters.GetLetters() {
			out.DeadLetters = append(out.DeadLetters, ControlDeadLetter{
				ID: l.GetId(), Processor: l.GetProcessor(), Source: l.GetSource(), Segment: l.GetSegment(),
				Position: l.GetPosition(), Key: l.GetKey(), EventID: l.GetEventId(), EventType: l.GetEventType(),
				Reason: l.GetReason(), ErrorType: l.GetErrorType(), ErrorMessage: l.GetErrorMessage(),
				BlockedBy: l.GetBlockedBy(), Attempts: l.GetAttempts(),
				ParkedAtMs: l.GetParkedAtMs(), LastAttemptAtMs: l.GetLastAttemptAtMs(),
			})
		}
	case *hubpb.ControlReply_Retry:
		out.Result, out.RetryResult, out.Detail = ControlRetried, r.Retry.GetResult(), r.Retry.GetDetail()
	case *hubpb.ControlReply_RetryAll:
		out.Result = ControlRetriedAll
		out.Retried, out.Failed, out.Blocked, out.Skipped = r.RetryAll.GetRetried(), r.RetryAll.GetFailed(), r.RetryAll.GetBlocked(), r.RetryAll.GetSkipped()
	}
	return out
}
