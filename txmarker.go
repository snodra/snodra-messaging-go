package snodra

import "context"

// transactionKey is the context key of the shared transaction marker.
type transactionKey struct{}

// WithTransaction marks ctx as carrying a transaction of owner (a message store, or anything that
// tells one store from another). Every message store calls it on the context its Begin returns,
// and on the contexts that bind a service's own transaction or session to it, so that another
// store, of any implementation, sees that a transaction it does not own is active and refuses it
// instead of writing beside it. See
// https://snodra.damoreira.com/docs/library-authors/message-store-add-ons/#rules-every-store-follows.
func WithTransaction(ctx context.Context, owner any) context.Context {
	return context.WithValue(ctx, transactionKey{}, owner)
}

// TransactionOwner is the owner ctx's innermost transaction marker names, and false when it
// carries none.
func TransactionOwner(ctx context.Context) (any, bool) {
	owner := ctx.Value(transactionKey{})
	return owner, owner != nil
}

// ForeignTransaction reports whether ctx carries the transaction marker of another owner than
// store.
func ForeignTransaction(ctx context.Context, store any) bool {
	owner, ok := TransactionOwner(ctx)
	return ok && owner != store
}
