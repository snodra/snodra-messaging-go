package snodra

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"reflect"
	"sync"
	"time"

	"github.com/snodra/snodra-messaging-go/internal/hubpb"
)

// Part is one target's answer to a [ScatterGather]: the service and instance that answered, and the
// answer decoded as R, or the target's failure. Err is an [*Error] with the target's code and
// message (its handler's error, or a failure the hub saw for that target, such as
// HANDLER_DISCONNECTED or RESOURCE_EXHAUSTED). A payload that does not decode as R is a plain
// error, not an [*Error]: the target answered, the caller could not read it.
type Part[R any] struct {
	Service, Instance string
	Value             R
	Err               error
}

// Gathered is everything a [ScatterGather] got by the hub's end.
type Gathered[R any] struct {
	// Parts holds one entry per answer, in arrival order, failed ones included.
	Parts []Part[R]
	// Targets is the parts the hub sent plus TimedOut: how many targets the gather had when it
	// ended at its deadline or with every target answered. When [MaxResults] ended it, the hub
	// cancels the targets still working and counts them nowhere (TimedOut is 0): 5 targets and
	// MaxResults(2) give Targets 2.
	Targets int
	// Failed counts the Parts whose Err is set.
	Failed int
	// TimedOut counts the targets that had not answered by the deadline (no part for them).
	TimedOut int
}

// ScatterGather asks every live instance of every owner of the query type of q (a scatter-gather) and
// collects their answers until the hub's end. Partial answers are answers: a gather where some
// targets failed or timed out still succeeds, and Gathered says what was missing.
//
// The options are those of [Send]: [Timeout] (or ctx's deadline, or [RequestTimeout]) is the
// deadline of the whole gather, after which the targets that have not answered count as
// TimedOut; [MaxResults] ends it after that many successful parts; [SendRetry] applies to the whole
// gather (a retry sends a new gather and collects from scratch). [RoutingKey] is ignored: the
// gather goes to one hub, unkeyed.
//
// A failed call is one of the errors of [Send]: an [*Error] for a failure of the whole gather
// (NO_HANDLER when the type has no live target, INVALID_REQUEST for a command type, an end that
// carries an error, whose parts are dropped, the library's own TIMEOUT when the hub's end did not
// come within the hub's bound plus 1 s),
// [ErrNeverSent], [ErrOutcomeUnknown] (the hub stream broke before the end: the parts received
// are dropped), the context's error, or a local failure.
// See https://snodra.damoreira.com/docs/library-authors/protocol/ (Scatter-gather).
func ScatterGather[R any](ctx context.Context, bus QueryBus, q Message, opts ...SendOption) (*Gathered[R], error) {
	app := bus.app
	out, err := prepare(ctx, app, hubpb.RequestKind_QUERY, hubpb.RequestMode_SCATTER_GATHER, q, reflect.TypeFor[R](), opts)
	if err != nil {
		return nil, err
	}
	if app.cfg.withoutHubs {
		// A gather is the hub's: no hub exists, so the refusal is permanent (never retried).
		return nil, hublessSendError(out.typ)
	}
	return retrying(ctx, hubpb.RequestKind_QUERY, out.policy, out.budget, out.chosen, func(timeout time.Duration) (*Gathered[R], error) {
		ans, err := app.attempt(ctx, out.tmpl, timeout)
		if err != nil {
			return nil, err
		}
		if ans.failure != nil {
			return nil, errorFromWire(out.typ, ans.failure)
		}
		if e := ans.end.GetError(); e != nil { // the hub ended the whole gather with an error
			return nil, errorFromWire(out.typ, e)
		}
		return assemble[R](app.cfg.codec, ans), nil
	})
}

// assemble is a gather's result from its parts (in arrival order) and its end; Failed is
// counted from the parts, so a part that does not decode counts.
func assemble[R any](codec PayloadCodec, ans answer) *Gathered[R] {
	g := &Gathered[R]{Parts: make([]Part[R], 0, len(ans.parts))}
	for _, p := range ans.parts {
		part := decodePart[R](codec, p)
		if part.Err != nil {
			g.Failed++
		}
		g.Parts = append(g.Parts, part)
	}
	g.TimedOut = int(ans.end.GetTimedOut())
	g.Targets = int(ans.end.GetParts()) + g.TimedOut
	return g
}

// decodePart is one part as the caller sees it: the target's value, or its failure, or the failure to
// decode its answer.
func decodePart[R any](codec PayloadCodec, p *hubpb.ReplyPart) Part[R] {
	part := Part[R]{Service: p.GetResponderService(), Instance: p.GetResponderInstance()}
	if e := p.GetError(); e != nil {
		part.Err = partError(e)
	} else if v, err := decodeAnswer[R](codec, p.GetPayload()); err != nil {
		part.Err = fmt.Errorf("snodra: cannot decode the answer of %s/%s: %w", part.Service, part.Instance, err)
	} else {
		part.Value = v
	}
	return part
}

// partError is a target's failure as the caller sees it: its code (an unknown one reads as
// HANDLER_ERROR) and the message the target or the hub gave, unchanged; the details only
// for HANDLER_ERROR, as for any error.
func partError(e *hubpb.Error) *Error {
	code := Code(e.GetCode())
	if code < CodeNoHandler || code > CodeCancelled {
		code = CodeHandlerError
	}
	out := &Error{Code: code, Message: e.GetMessage()}
	if code == CodeHandlerError && len(e.GetDetails()) > 0 {
		out.Details = append([]byte(nil), e.GetDetails()...)
	}
	return out
}

// ScatterGatherStream is [ScatterGather] as a sequence: each part as it arrives, in arrival
// order, until the hub's end. Nothing is sent until the range starts; each range sends the query
// anew.
//
//	for part, err := range snodra.ScatterGatherStream[Stock](ctx, app.Queries(), GetStock{SKU: "s-1"}) {
//		if err != nil {
//			return err // the last thing the sequence yields
//		}
//		...
//	}
//
// A part's Err is the target's failure, as in [Gathered]; an error yielded is the failure of the
// whole gather (the errors of [ScatterGather]) and the last thing the sequence yields. The retry
// policy applies until the first part arrives (a retry is a new gather); after it, a failure ends
// the sequence. Breaking out of the loop abandons the gather: its later parts are dropped, and the
// hub cancels its targets at its own end.
func ScatterGatherStream[R any](ctx context.Context, bus QueryBus, q Message, opts ...SendOption) iter.Seq2[Part[R], error] {
	return func(yield func(Part[R], error) bool) {
		app := bus.app
		out, err := prepare(ctx, app, hubpb.RequestKind_QUERY, hubpb.RequestMode_SCATTER_GATHER, q, reflect.TypeFor[R](), opts)
		if err != nil {
			yield(Part[R]{}, err)
			return
		}
		if app.cfg.withoutHubs {
			yield(Part[R]{}, hublessSendError(out.typ))
			return
		}
		ctx, stop := context.WithCancel(ctx)
		inbox := &gatherInbox{wake: make(chan struct{}, 1)}
		var failed error // the gather's failure, read once done is closed
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, err := retrying(ctx, hubpb.RequestKind_QUERY, out.policy, out.budget, out.chosen, func(timeout time.Duration) (struct{}, error) {
				ans, err := app.attemptGather(ctx, out.tmpl, timeout, inbox.push)
				switch {
				case err != nil:
				case ans.failure != nil:
					err = errorFromWire(out.typ, ans.failure)
				case ans.end.GetError() != nil:
					err = errorFromWire(out.typ, ans.end.GetError())
				}
				if err != nil && inbox.arrived() {
					// A part arrived: a new gather would answer it again, so the failure is final.
					return struct{}{}, &finalGatherError{err}
				}
				return struct{}{}, err
			})
			var final *finalGatherError
			if errors.As(err, &final) {
				err = final.err
			}
			failed = err
		}()
		// The attempt ends before the sequence returns: nothing of it outlives the range.
		defer func() {
			stop()
			<-done
		}()
		for {
			select {
			case <-inbox.wake:
				for _, p := range inbox.take() {
					if !yield(decodePart[R](app.cfg.codec, p), nil) {
						return
					}
				}
			case <-done:
				for _, p := range inbox.take() {
					if !yield(decodePart[R](app.cfg.codec, p), nil) {
						return
					}
				}
				if failed != nil {
					yield(Part[R]{}, failed)
				}
				return
			}
		}
	}
}

// gatherInbox holds the parts of a ScatterGatherStream until the caller reads them; push runs
// under the pending calls' lock and never blocks.
type gatherInbox struct {
	mu    sync.Mutex
	parts []*hubpb.ReplyPart
	any   bool
	wake  chan struct{}
}

func (b *gatherInbox) push(p *hubpb.ReplyPart) {
	b.mu.Lock()
	b.parts = append(b.parts, p)
	b.any = true
	b.mu.Unlock()
	select {
	case b.wake <- struct{}{}:
	default:
	}
}

func (b *gatherInbox) take() []*hubpb.ReplyPart {
	b.mu.Lock()
	defer b.mu.Unlock()
	got := b.parts
	b.parts = nil
	return got
}

func (b *gatherInbox) arrived() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.any
}

// finalGatherError is a failure of a ScatterGatherStream after a part arrived: never retried.
type finalGatherError struct{ err error }

func (e *finalGatherError) Error() string { return e.err.Error() }
