// Package mongo is the MongoDB message-store add-on: the core's snodra.MessageStore over the
// service's own MongoDB database, in the collections and with the document fields every Snodra
// library writes, as specified by the published MongoDB layout. Existing data written by another
// Snodra library stays readable without a migration.
//
// # A replica set
//
// The store's transactions are MongoDB multi-document transactions on a client session, which
// MongoDB runs only on a replica set (a single-node one is enough). [Store.Begin] starts a
// transaction and returns a context that carries it: an [snodra.OutboxStore.Append] or a
// [snodra.ProcessedStore.Record] recorded with it commits or rolls back with the service's own
// writes. A service that already runs a MongoDB transaction binds its session with
// [Store.WithSession]; [Store.Session] returns the session a handler received, so the handler's own
// documents join the same transaction. A write outside any transaction is a single-document write
// that commits on its own.
//
// # The layout
//
// The store keeps the shared collections (outbox, processed_events, dead_letters,
// processor_control, external_calls, sagas, saga_dispatch, saga_dispatch_leases, deadlines,
// saga_failures). [Store.InitSchema] creates every index and TTL index idempotently, which also
// creates the collections a transaction writes to before the first transaction does; give every
// instance sharing a database the same retentions. [Store.CheckSchema] only checks the indexes.
// The page https://snodra.damoreira.com/docs/library-authors/mongodb-layout/ is the layout's
// normative reference.
//
// # The stores
//
// Every port is implemented: the outbox, the processed-event markers (with a reset's marker
// deletion), the dead letters, the processor control, the external calls, the sagas and their
// dispatch, deadlines and failures.
//
// Times the store stamps itself (a claim's lease, an entry's sending and its failure) come from
// the application's clock ([Store.UseClock]), never the database's. MongoDB has no notification
// the add-on listens on: the outbox relay polls, and OnAppend registers nothing.
//
// The store is safe for concurrent use, but a transaction's context is not: MongoDB sessions are
// not safe for concurrent use, so one transaction's writes run one at a time. Store.Close
// disconnects a client the store created and leaves a service's own client open.
package mongo

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/connstring"

	snodra "github.com/snodra/snodra-messaging-go"
	"github.com/snodra/snodra-messaging-go/env"
)

// Name is the store's name (snodra.MessageStore.Name), as every Snodra MongoDB add-on reports it.
const Name = "mongo"

// The store's defaults. A Config's zero value takes them; the retentions are the layout's
// defaults, the same in every MongoDB add-on.
const (
	// DefaultOutboxRetention keeps sent outbox entries this long (their sentAt TTL).
	DefaultOutboxRetention = 7 * 24 * time.Hour
	// DefaultIdempotencyRetention keeps processed-event markers this long (their processedAt TTL).
	DefaultIdempotencyRetention = 30 * 24 * time.Hour
	// DefaultExternalCallsRetention keeps external-call records this long after their last update.
	DefaultExternalCallsRetention = 30 * 24 * time.Hour
	// DefaultSagasEndedRetention keeps ended sagas this long.
	DefaultSagasEndedRetention = 30 * 24 * time.Hour
	// DefaultSagasDispatchRetention keeps dispatched saga entries this long.
	DefaultSagasDispatchRetention = 7 * 24 * time.Hour
	// DefaultDeadlinesRetention keeps fired or cancelled deadlines this long.
	DefaultDeadlinesRetention = 7 * 24 * time.Hour
	// DefaultSagasFailedRetention keeps what failed for good this long: entries given up on and
	// parked saga failures.
	DefaultSagasFailedRetention = 30 * 24 * time.Hour
)

// Config is how the store reaches its database and how long it keeps what the retentions let go.
// URI is required, and Database unless the URI names one; a client the service already owns is passed to
// [NewWithClient] instead.
type Config struct {
	// URI is the MongoDB connection string (mongodb://... or mongodb+srv://...). It is required
	// for [New]; [NewWithClient] ignores it.
	URI string
	// Database is the service's own database, which holds the shared collections. Empty, [New]
	// takes the database URI names; with neither, New fails. [NewWithClient] takes its own.
	Database string
	// OutboxRetention keeps sent outbox entries this long (default 7 days).
	OutboxRetention time.Duration
	// IdempotencyRetention keeps processed-event markers this long (default 30 days).
	IdempotencyRetention time.Duration
	// ExternalCallsRetention keeps external-call records this long after their last update
	// (default 30 days).
	ExternalCallsRetention time.Duration
	// SagasEndedRetention keeps ended sagas this long (default 30 days).
	SagasEndedRetention time.Duration
	// SagasDispatchRetention keeps dispatched saga entries this long (default 7 days).
	SagasDispatchRetention time.Duration
	// DeadlinesRetention keeps fired or cancelled deadlines this long (default 7 days).
	DeadlinesRetention time.Duration
	// SagasFailedRetention keeps what failed for good this long (default 30 days): saga entries given
	// up on and parked saga failures.
	SagasFailedRetention time.Duration

	// envErr is what FromEnv could not read; New and NewWithClient fail with it.
	envErr error
}

// FromEnv returns a Config from the shared variables
// (https://snodra.damoreira.com/docs/library-authors/configuration/#sql-and-mongodb-add-ons):
// SNODRA_STORE_MONGO_URI (required) and SNODRA_STORE_MONGO_DATABASE (optional when the URI names a
// database; set, it wins over the URI's), and the retentions, each
// positive and each also in its unit form (SNODRA_OUTBOX_RETENTION=7d), never both:
// SNODRA_OUTBOX_RETENTION_MS (OutboxRetention), SNODRA_IDEMPOTENCY_RETENTION_MS
// (IdempotencyRetention), SNODRA_EXTERNAL_CALLS_RETENTION_MS (ExternalCallsRetention),
// SNODRA_SAGAS_ENDED_RETENTION_MS (SagasEndedRetention), SNODRA_SAGAS_DISPATCH_RETENTION_MS
// (SagasDispatchRetention), SNODRA_SAGAS_FAILED_RETENTION_MS (SagasFailedRetention) and
// SNODRA_DEADLINES_RETENTION_MS (DeadlinesRetention). A variable that is not set keeps the
// field's default, and so does a blank one; a value that does not parse, or a duration in both
// forms, makes New fail with snodra.ErrInvalid, naming the variables.
func FromEnv() Config {
	config := Config{
		URI:      strings.TrimSpace(os.Getenv("SNODRA_STORE_MONGO_URI")),
		Database: strings.TrimSpace(os.Getenv("SNODRA_STORE_MONGO_DATABASE")),
	}
	config.envErr = readRetentions(&config)
	return config
}

// Format prints the configuration for every verb that reaches a Formatter: of the URI, only its
// scheme (redactedURL).
func (c Config) Format(f fmt.State, _ rune) {
	_, _ = fmt.Fprintf(f, "mongo.Config{URI: %s, Database: %s}", redactedURL(c.URI), c.Database)
}

// LogValue is what log/slog writes for the configuration: its Format text, never a password.
func (c Config) LogValue() slog.Value { return slog.StringValue(fmt.Sprint(c)) }

// redactedURL is what a printed Config shows of a connection string: "scheme://<hidden>" when it
// starts with a plain scheme (letters, digits, '+', '-' and '.' before the first "://"),
// "<hidden>" for anything else, and "" for an empty one. No other part is shown, since any of
// them may carry a secret: credentials, a password parameter, a key/value DSN.
func redactedURL(raw string) string {
	if raw == "" {
		return ""
	}
	scheme, _, found := strings.Cut(raw, "://")
	if !found || scheme == "" || strings.TrimFunc(scheme, isSchemeRune) != "" {
		return "<hidden>"
	}
	return scheme + "://<hidden>"
}

// isSchemeRune reports whether r may appear in a URL scheme.
func isSchemeRune(r rune) bool {
	return r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '+' || r == '-' || r == '.'
}

// retention is one retention setting: its Config field, the variable FromEnv reads it from (the
// same name in every Snodra library), its value and where it is kept.
type retention struct {
	field, name string
	value       time.Duration
	target      *time.Duration
}

// retentionFields are config's retentions, in a stable order.
func retentionFields(config *Config) []retention {
	all := []retention{
		{"OutboxRetention", "SNODRA_OUTBOX_RETENTION_MS", 0, &config.OutboxRetention},
		{"IdempotencyRetention", "SNODRA_IDEMPOTENCY_RETENTION_MS", 0, &config.IdempotencyRetention},
		{"ExternalCallsRetention", "SNODRA_EXTERNAL_CALLS_RETENTION_MS", 0, &config.ExternalCallsRetention},
		{"SagasEndedRetention", "SNODRA_SAGAS_ENDED_RETENTION_MS", 0, &config.SagasEndedRetention},
		{"SagasDispatchRetention", "SNODRA_SAGAS_DISPATCH_RETENTION_MS", 0, &config.SagasDispatchRetention},
		{"DeadlinesRetention", "SNODRA_DEADLINES_RETENTION_MS", 0, &config.DeadlinesRetention},
		{"SagasFailedRetention", "SNODRA_SAGAS_FAILED_RETENTION_MS", 0, &config.SagasFailedRetention},
	}
	for i := range all {
		all[i].value = *all[i].target
	}
	return all
}

// retentionVariables are config's retentions by variable, with their values.
func retentionVariables(config Config) []retention {
	return retentionFields(&config)
}

// readRetentions reads the retention variables that are set into config: each a positive
// duration, in either form. A value that does not parse is an error naming its variable.
func readRetentions(config *Config) error {
	get := env.Lookup(os.Getenv)
	for _, r := range retentionFields(config) {
		d, ok, err := env.Duration(get, r.name)
		if err != nil {
			return fmt.Errorf("%w: %w", snodra.ErrInvalid, err)
		}
		if ok && d <= 0 {
			return invalidf("needs %s to be positive, got %v", r.name, d)
		}
		if ok {
			*r.target = d
		}
	}
	return nil
}

// Store is the MongoDB message store. Construct it with [New] or [NewWithClient]. Every reference
// to one Store is that store; do not copy the struct.
type Store struct {
	client     *mongo.Client
	db         *mongo.Database
	settings   Config
	ownsClient bool

	clockMu sync.RWMutex
	clock   func() time.Time

	closed atomic.Bool
}

// Compile-time checks: the store implements the message store and its lifecycle.
var (
	_ snodra.MessageStore      = (*Store)(nil)
	_ snodra.StoreLifecycle    = (*Store)(nil)
	_ snodra.RetentionReporter = (*Store)(nil)
)

// New creates the store over config.URI and config.Database (the database the URI names when
// Database is empty; Database wins when both name one), with a client it owns and
// [Store.Close] disconnects. It does not reach the server: [Store.InitSchema] or the first
// operation connects, and a bad URI or a missing database fails here with snodra.ErrInvalid.
func New(config Config) (*Store, error) {
	if config.envErr != nil {
		return nil, config.envErr
	}
	uri := strings.TrimSpace(config.URI)
	if uri == "" {
		return nil, invalidf("needs a connection string (Config.URI, SNODRA_STORE_MONGO_URI)")
	}
	database := strings.TrimSpace(config.Database)
	if database == "" {
		// The database the connection string names, as Spring's spring.mongodb.uri gives it.
		parsed, err := connstring.Parse(uri)
		if err != nil {
			return nil, invalidf("cannot read the connection string: %v", err)
		}
		database = parsed.Database
	}
	if database == "" {
		return nil, invalidf("needs a database: set Config.Database (SNODRA_STORE_MONGO_DATABASE) or name one in the connection string (Config.URI, SNODRA_STORE_MONGO_URI)")
	}
	settings, err := settingsOf(config, database)
	if err != nil {
		return nil, err
	}
	clientOptions := options.Client().ApplyURI(uri)
	if err := clientOptions.Validate(); err != nil {
		return nil, invalidf("cannot read the connection string: %v", err)
	}
	client, err := mongo.Connect(clientOptions)
	if err != nil {
		return nil, invalidf("cannot open a MongoDB client: %v", err)
	}
	return &Store{
		client:     client,
		db:         client.Database(database),
		settings:   settings,
		ownsClient: true,
		clock:      time.Now,
	}, nil
}

// NewWithClient creates the store over database on a client the service owns and configures (its
// TLS, credentials and pool): the store does not disconnect it and [Store.Close] does nothing to
// it, so the store keeps working after Close for as long as the client does. config.URI is
// ignored. A nil client or an empty database is snodra.ErrInvalid.
func NewWithClient(client *mongo.Client, database string, config Config) (*Store, error) {
	if config.envErr != nil {
		return nil, config.envErr
	}
	if client == nil {
		return nil, invalidf("needs a MongoDB client")
	}
	database = strings.TrimSpace(database)
	if database == "" {
		return nil, invalidf("needs a database")
	}
	config.URI = ""
	settings, err := settingsOf(config, database)
	if err != nil {
		return nil, err
	}
	return &Store{
		client:   client,
		db:       client.Database(database),
		settings: settings,
		clock:    time.Now,
	}, nil
}

// settingsOf fills the defaults and validates the retentions.
func settingsOf(config Config, database string) (Config, error) {
	settings := config
	settings.Database = database
	if settings.OutboxRetention == 0 {
		settings.OutboxRetention = DefaultOutboxRetention
	}
	if settings.IdempotencyRetention == 0 {
		settings.IdempotencyRetention = DefaultIdempotencyRetention
	}
	if settings.ExternalCallsRetention == 0 {
		settings.ExternalCallsRetention = DefaultExternalCallsRetention
	}
	if settings.SagasEndedRetention == 0 {
		settings.SagasEndedRetention = DefaultSagasEndedRetention
	}
	if settings.SagasDispatchRetention == 0 {
		settings.SagasDispatchRetention = DefaultSagasDispatchRetention
	}
	if settings.DeadlinesRetention == 0 {
		settings.DeadlinesRetention = DefaultDeadlinesRetention
	}
	if settings.SagasFailedRetention == 0 {
		settings.SagasFailedRetention = DefaultSagasFailedRetention
	}
	for _, retention := range retentionVariables(settings) {
		if retention.value < 0 {
			return Config{}, invalidf("needs a %s (%s) of at least 0, has %s", retention.field, retention.name, snodra.DurationText(retention.value))
		}
		if seconds := retention.value / time.Second; seconds > 1<<31-1 {
			// MongoDB's expireAfterSeconds is a 32-bit integer.
			return Config{}, invalidf("needs a %s (%s) of at most %s (MongoDB's expireAfterSeconds is 32-bit), has %s",
				retention.field, retention.name, snodra.DurationText(time.Duration(1<<31-1)*time.Second), snodra.DurationText(retention.value))
		}
	}
	return settings, nil
}

// Name returns "mongo".
func (s *Store) Name() string { return Name }

// Client is the MongoDB client the store runs on: the one New created, or the service's own.
func (s *Store) Client() *mongo.Client { return s.client }

// Database is the service's database the store keeps its collections in.
func (s *Store) Database() *mongo.Database { return s.db }

// Settings returns the store's normalized settings.
func (s *Store) Settings() Config { return s.settings }

// Retentions are the retentions that guard a lease of the core (snodra.RetentionReporter): the
// application refuses one that is not longer than its lease.
func (s *Store) Retentions() snodra.StoreRetentions {
	return snodra.StoreRetentions{ExternalCalls: s.settings.ExternalCallsRetention, SagasDispatch: s.settings.SagasDispatchRetention}
}

// UseClock sets the application's clock: what the store stamps the times it sets itself with (an
// outbox entry's sending and failure, a claim's lease). A nil clock restores the wall clock. The
// clock must not call the store.
func (s *Store) UseClock(now func() time.Time) {
	if now == nil {
		now = time.Now
	}
	s.clockMu.Lock()
	s.clock = now
	s.clockMu.Unlock()
}

// now is the application's clock.
func (s *Store) now() time.Time {
	s.clockMu.RLock()
	clock := s.clock
	s.clockMu.RUnlock()
	if clock == nil {
		return time.Now()
	}
	return clock()
}

// Close disconnects a client the store created and does nothing to a service's own. Calling Close
// more than once is a no-op. A store that owns its client cannot reach the database after Close;
// one created with [NewWithClient] keeps working for as long as the service's client does.
func (s *Store) Close(ctx context.Context) error {
	if s.closed.Swap(true) {
		return nil
	}
	if s.ownsClient && s.client != nil {
		return s.client.Disconnect(ctx)
	}
	return nil
}

// InitSchema creates every index and TTL index of the layout, idempotently: the outbox relay
// index, the dead letters' three, the saga indexes and the retention TTLs of the store's Config.
// Creating them creates the collections a transaction writes to before the first transaction
// does. Neither an index that exists nor its options change. config is the application's
// read-only settings and is not used.
func (s *Store) InitSchema(ctx context.Context, config *snodra.Config) error {
	return s.ensureIndexes(ctx)
}

// CheckSchema fails unless the database has every collection and index [Store.InitSchema]
// creates, with the same keys, TTLs and uniqueness; it creates nothing. A service that runs its
// own migrations calls it instead of InitSchema.
func (s *Store) CheckSchema(ctx context.Context) error {
	return s.checkIndexes(ctx)
}

// Background runs nothing: MongoDB's TTL monitor deletes expired documents on the server, so the
// store has no purge of its own. It returns at once.
func (s *Store) Background(ctx context.Context) error { return nil }

// Begin starts a transaction on a client session and returns a context that carries it:
// Outbox.Append and Processed.Record called with it join the transaction, and so do the service's
// own writes through [Store.WithSession] (or the session [Store.Session] returns).
func (s *Store) Begin(ctx context.Context) (context.Context, snodra.Tx, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	session, err := s.client.StartSession()
	if err != nil {
		return nil, nil, storeError(err)
	}
	if err := session.StartTransaction(); err != nil {
		session.EndSession(context.Background())
		return nil, nil, storeError(err)
	}
	started := &storeTx{store: s, session: session, base: s.committed(ctx)}
	return snodra.WithTransaction(context.WithValue(mongo.NewSessionContext(ctx, session), txKey{}, started), s), started, nil
}

// Outbox returns the outbox.
func (s *Store) Outbox() snodra.OutboxStore { return mongoOutbox{store: s} }

// Processed returns the processed-event markers.
func (s *Store) Processed() snodra.ProcessedStore { return mongoProcessed{store: s} }

// DeadLetters returns the dead-letter port, implemented on the shared dead_letters collection.
func (s *Store) DeadLetters() snodra.DeadLetterStore { return mongoDeadLetters{store: s} }

// Control returns the processor-control port, implemented on the shared processor_control
// collection.
func (s *Store) Control() snodra.ProcessorControlStore { return mongoControl{store: s} }

// ExternalCalls returns the external-call port, implemented on the shared external_calls
// collection.
func (s *Store) ExternalCalls() snodra.ExternalCallStore { return mongoExternalCalls{store: s} }

// Sagas returns the saga ports, implemented on the shared saga, dispatch, deadline and failure
// collections and the processed-event markers.
func (s *Store) Sagas() snodra.SagaStores {
	return snodra.SagaStores{
		Sagas:     mongoSagaRepository{store: s},
		Dispatch:  mongoSagaDispatch{store: s},
		Deadlines: mongoSagaDeadlines{store: s},
		Failures:  mongoSagaFailures{store: s},
		Markers:   mongoSagaMarkers{store: s},
	}
}

// ---- sessions and transactions ---------------------------------------------------------------

// txKey is the context key of a transaction Begin started.
type txKey struct{}

// serviceSessionKey is the context key of a session the service bound with WithSession.
type serviceSessionKey struct{}

// storeTx is a transaction Begin started: its session, and the context before the session was
// attached, which a write after the transaction ended (and every read of committed state) runs
// with. Commit and Rollback end it.
type storeTx struct {
	store   *Store
	session *mongo.Session
	base    context.Context

	mu    sync.Mutex
	ended atomic.Bool
}

// Commit writes the transaction, all or nothing; then it ends the session.
func (t *storeTx) Commit(ctx context.Context) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ended.Swap(true) {
		return nil
	}
	err := t.session.CommitTransaction(ctx)
	endSession(t.session, ctx)
	return storeError(err)
}

// Rollback abandons the transaction; it never fails, and a transaction that ended already is a
// no-op.
func (t *storeTx) Rollback(ctx context.Context) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ended.Swap(true) {
		return nil
	}
	_ = t.session.AbortTransaction(ctx)
	endSession(t.session, ctx)
	return nil
}

// endSession ends session, with a short context of its own when ctx is done, so a cancelled
// commit or rollback still releases it.
func endSession(session *mongo.Session, ctx context.Context) {
	if ctx == nil || ctx.Err() != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
	}
	session.EndSession(ctx)
}

// serviceSession is a session the service bound with WithSession, and the context before it was
// attached.
type serviceSession struct {
	session *mongo.Session
	base    context.Context
}

// WithSession binds the service's own session to ctx, so an append or a marker recorded with the
// returned context runs in the transaction the service started on the session, and commits or
// rolls back with the service's writes. The session must come from the store's client
// ([Store.Client] or [Store.Database]'s); the store does not start, commit or abort anything on
// it. A nil session returns ctx, and a session bound over a store transaction replaces it.
func (s *Store) WithSession(ctx context.Context, session *mongo.Session) context.Context {
	if session == nil {
		return ctx
	}
	base := s.committed(ctx)
	bound := &serviceSession{session: session, base: base}
	return snodra.WithTransaction(context.WithValue(mongo.NewSessionContext(base, session), serviceSessionKey{}, bound), s)
}

// Session returns the session carried by ctx: the one [Store.Begin] started while it runs, or the
// service's own bound with [Store.WithSession]. A handler runs its own writes in the transaction
// with it, since ctx already carries the session:
//
//	session, ok := store.Session(ctx)
//	if !ok {
//		return errors.New("no message-store session in this context")
//	}
//	_, err := store.Database().Collection("orders").InsertOne(ctx, order)
//
// ok is false for a plain context and for a transaction of another store.
func (s *Store) Session(ctx context.Context) (*mongo.Session, bool) {
	if started, ok := ctx.Value(txKey{}).(*storeTx); ok {
		if started.store != s || started.ended.Load() {
			return nil, false
		}
		return started.session, true
	}
	if bound, ok := ctx.Value(serviceSessionKey{}).(*serviceSession); ok && bound != nil {
		return bound.session, true
	}
	if session := mongo.SessionFromContext(ctx); session != nil {
		return session, true
	}
	return nil, false
}

// scope returns the context an append or a marker runs with: ctx itself when it carries this
// store's live transaction or a service session, the context before it when the transaction
// ended, and a context carrying another store's transaction is refused. The driver reads the
// session from the context, so returning ctx is what joins it.
func (s *Store) scope(ctx context.Context) (context.Context, error) {
	if snodra.ForeignTransaction(ctx, s) {
		return nil, invalidf("was given another message store's transaction")
	}
	if started, ok := ctx.Value(txKey{}).(*storeTx); ok {
		if started.store != s {
			return nil, invalidf("was given another MongoDB message store's transaction")
		}
		if started.ended.Load() {
			return started.base, nil
		}
		return ctx, nil
	}
	return ctx, nil
}

// committed is ctx without a session this store knows: reads of committed state and writes that
// commit on their own use it, so they never join an open transaction. A transaction's base is
// returned for any *Store's transaction, not only this store's, so a call cannot inherit another
// store's session either.
func (s *Store) committed(ctx context.Context) context.Context {
	if started, ok := ctx.Value(txKey{}).(*storeTx); ok {
		return started.base
	}
	if bound, ok := ctx.Value(serviceSessionKey{}).(*serviceSession); ok && bound != nil {
		return bound.base
	}
	return ctx
}

// ---- errors -----------------------------------------------------------------------------------

// The server error codes the store maps to snodra.ErrConflict.
const (
	duplicateKeyCode  = 11000
	writeConflictCode = 112
)

// transientTransaction is the label MongoDB puts on an error a retry of the whole transaction may
// resolve.
const transientTransaction = "TransientTransactionError"

// invalidf is a bad argument: errors.Is finds snodra.ErrInvalid.
func invalidf(format string, args ...any) error {
	return fmt.Errorf("%w: the MongoDB message store %s", snodra.ErrInvalid, fmt.Sprintf(format, args...))
}

// isDuplicateKey reports whether err is a duplicate key (code 11000).
func isDuplicateKey(err error) bool { return mongo.IsDuplicateKeyError(err) }

// storeError is what a driver error means to the store: a duplicate key, a write conflict or an
// error labeled a transient transaction error is snodra.ErrConflict (a retry of the whole
// attempt resolves it); every other error is returned as it is.
func storeError(err error) error {
	if err == nil {
		return nil
	}
	var command mongo.CommandError
	if errors.As(err, &command) {
		if command.Code == duplicateKeyCode || command.Code == writeConflictCode ||
			command.HasErrorLabel(transientTransaction) {
			return fmt.Errorf("%w: %s", snodra.ErrConflict, command.Message)
		}
		return err
	}
	var write mongo.WriteException
	if errors.As(err, &write) {
		if write.HasErrorCode(duplicateKeyCode) || write.HasErrorCode(writeConflictCode) ||
			write.HasErrorLabel(transientTransaction) {
			return fmt.Errorf("%w: %s", snodra.ErrConflict, write.Error())
		}
		return err
	}
	if mongo.IsDuplicateKeyError(err) {
		return fmt.Errorf("%w: %s", snodra.ErrConflict, err.Error())
	}
	return err
}
