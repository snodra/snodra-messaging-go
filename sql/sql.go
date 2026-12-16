// Package sql is the SQL message-store add-on: the core's snodra.MessageStore on PostgreSQL 13
// or later, or MySQL 8.0.17 or later on InnoDB with a strict sql_mode (MariaDB is not supported).
// It keeps the events a service publishes (the outbox), the processed-event markers, the dead
// letters, the processor control state, the idempotent external calls and the sagas in the
// service's own database, in the tables of the shared SQL layout version 1.
//
// # The transaction is the service's
//
// [Store.Begin] starts a transaction and returns a context that carries it: an append or a marker
// recorded with that context joins it, so the service's rows and the library's commit or roll
// back together. A service that already runs a transaction through database/sql binds it with
// [Store.WithTx] (a *sql.Tx) or [Store.WithConn] (a *sql.Conn the service keeps in a transaction
// of its own); [Store.Tx] returns the *sql.Tx a handler received, so the handler's own writes run
// in the same transaction. A store call with a context that carries none runs in a short
// transaction of its own. Every transaction the store runs on its own (a claim, a purge) is READ
// COMMITTED.
//
// # The layout
//
// The schema files are the published reference files, byte for byte
// (schema/postgresql/V1__snodra.sql and schema/mysql/V1__snodra.sql), embedded in the binary and
// checked against their published SHA-256 values. [Store.InitSchema] applies version 1 unless the
// database has it or later, under the database lock the shared layout fixes, so instances of any
// Snodra library starting together apply it once. [Store.CheckSchema] only checks it, for a
// service that runs its own migrations. Schema versions are additive: code that knows version 1
// reads a database at version 1 or later.
//
// # The stores
//
// Every port is implemented: the outbox, the processed-event markers (with a reset's marker
// deletion), the dead letters, the processor control, the external calls, the sagas and their
// dispatch, deadlines and failures.
//
// Times the store stamps itself (an entry's sending, a claim's lease) come from the application's
// clock ([Store.UseClock]), never the database's. On PostgreSQL an append's transaction sends
// pg_notify on "snodra_outbox" and [OutboxStore.OnAppend] listens on a connection of its own, so a
// relay claims as soon as an append commits; MySQL has no such notification and the relay polls.
//
// The store is safe for concurrent use. It owns the *sql.DB [Store.DB] returns; [Store.Close]
// closes the pool, ends the listener and nothing else.
package sql

import (
	"context"
	stdSQL "database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	_ "github.com/jackc/pgx/v5/stdlib" // the "pgx" database/sql driver

	snodra "github.com/snodra/snodra-messaging-go"
	"github.com/snodra/snodra-messaging-go/env"
)

// The names the store reports (snodra.MessageStore.Name).
const (
	// NamePostgres is the PostgreSQL store's name.
	NamePostgres = "postgres"
	// NameMySQL is the MySQL store's name.
	NameMySQL = "mysql"
)

// Dialect is the database the store runs on (SNODRA_STORE_SQL_DIALECT).
type Dialect string

// The dialects the add-on implements.
const (
	PostgreSQL Dialect = "postgresql"
	MySQL      Dialect = "mysql"
)

// The store's defaults. A Config's zero value takes them; the retentions are the shared layout's
// defaults, the same in every SQL add-on.
const (
	// DefaultMaxOpenConns is the default connection pool size. The store needs at least two
	// connections: a write that commits on its own inside the service's transaction takes a
	// second one.
	DefaultMaxOpenConns = 10
	// DefaultMaxIdleConns is the default number of idle connections kept.
	DefaultMaxIdleConns = 5
	// DefaultConnMaxLifetime is how long a pooled connection is reused.
	DefaultConnMaxLifetime = 30 * time.Minute
	// DefaultPurgeInterval is how often the store deletes what the retentions let go.
	DefaultPurgeInterval = time.Minute
	// DefaultOutboxRetention keeps sent outbox entries this long.
	DefaultOutboxRetention = 7 * 24 * time.Hour
	// DefaultIdempotencyRetention keeps processed-event markers this long.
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
// URL is required and names the database: postgres:// or postgresql:// for PostgreSQL, mysql://
// (or a native go-sql-driver DSN) for MySQL.
type Config struct {
	// URL is the database to use: postgres://user:password@host:port/database?params,
	// postgresql://..., mysql://user:password@host:port/database?params, or a native
	// go-sql-driver/mysql DSN. It is required.
	URL string
	// Dialect names the database (PostgreSQL or MySQL); empty reads it from URL's scheme.
	Dialect Dialect
	// MaxOpenConns is the connection pool's size (default 10, at least 2): a write that commits
	// on its own inside the service's transaction takes a second connection. Each idempotent
	// event in flight (snodra.IdempotentEventHandler) takes two, so size the pool above the
	// number of processors plus the concurrent snodra.AcceptExternal calls.
	MaxOpenConns int
	// MaxIdleConns is how many idle connections the pool keeps (default 5).
	MaxIdleConns int
	// ConnMaxLifetime is how long a pooled connection is reused (default 30 minutes).
	ConnMaxLifetime time.Duration
	// Notify is the PostgreSQL wake-up (pg_notify/LISTEN), on when nil (the default): an append
	// wakes the relays at once. Off (new(false)), appends keep no listener and the relay polls. It
	// has no effect on MySQL, which always polls.
	Notify *bool
	// PurgeInterval is how often the background purge runs (default one minute); a negative
	// value turns it off and the service purges by other means.
	PurgeInterval time.Duration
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
	// SagasFailedRetention keeps what failed for good this long (default 30 days): saga entries
	// given up on and parked saga failures.
	SagasFailedRetention time.Duration

	// envErr is what FromEnv could not read; New fails with it.
	envErr error
}

// FromEnv returns a Config from the shared variables
// (https://snodra.damoreira.com/docs/library-authors/configuration/#sql-and-mongodb-add-ons):
// SNODRA_STORE_SQL_URL (required), SNODRA_STORE_SQL_DIALECT (optional: postgresql or mysql, in any
// case), SNODRA_STORE_SQL_NOTIFY (a boolean, default true), SNODRA_STORE_SQL_PURGE_INTERVAL_MS
// (default 60000; 0 turns the purge off) and the retentions, each positive:
// SNODRA_OUTBOX_RETENTION_MS (OutboxRetention), SNODRA_IDEMPOTENCY_RETENTION_MS
// (IdempotencyRetention), SNODRA_EXTERNAL_CALLS_RETENTION_MS (ExternalCallsRetention),
// SNODRA_SAGAS_ENDED_RETENTION_MS (SagasEndedRetention), SNODRA_SAGAS_DISPATCH_RETENTION_MS
// (SagasDispatchRetention), SNODRA_SAGAS_FAILED_RETENTION_MS (SagasFailedRetention) and
// SNODRA_DEADLINES_RETENTION_MS (DeadlinesRetention). Every duration also takes its unit form
// (SNODRA_OUTBOX_RETENTION=7d), never both. A blank variable is unset and keeps the field's
// default. The old SNODRA_STORE_SQL_DRIVER, a duration in both forms or a value that does not
// parse makes New fail with snodra.ErrInvalid, naming the variables. The other fields keep their
// defaults; set them on the returned value.
func FromEnv() Config {
	get := env.Lookup(os.Getenv)
	url, _ := env.Value(get, "SNODRA_STORE_SQL_URL")
	config := Config{URL: url}
	fail := func(err error) {
		if err != nil && config.envErr == nil {
			config.envErr = fmt.Errorf("%w: %w", snodra.ErrInvalid, err)
		}
	}
	fail(env.RefuseOldNames(get, []env.Rename{{Old: "SNODRA_STORE_SQL_DRIVER", New: "SNODRA_STORE_SQL_DIALECT"}}))
	if value, ok := env.Value(get, "SNODRA_STORE_SQL_DIALECT"); ok {
		switch Dialect(strings.ToLower(value)) {
		case PostgreSQL:
			config.Dialect = PostgreSQL
		case MySQL:
			config.Dialect = MySQL
		default:
			fail(fmt.Errorf("SNODRA_STORE_SQL_DIALECT is %q: one of %s, %s", value, PostgreSQL, MySQL))
		}
	}
	if on, ok, err := env.Flag(get, "SNODRA_STORE_SQL_NOTIFY"); err != nil {
		fail(err)
	} else if ok {
		config.Notify = &on
	}
	if d, ok, err := env.Duration(get, "SNODRA_STORE_SQL_PURGE_INTERVAL_MS"); err != nil {
		fail(err)
	} else if ok {
		if d == 0 {
			d = -1
		}
		config.PurgeInterval = d
	}
	fail(readRetentions(get, &config))
	return config
}

// Format prints the configuration for every verb that reaches a Formatter: of the URL, only its
// scheme (redactedURL).
func (c Config) Format(f fmt.State, _ rune) {
	_, _ = fmt.Fprintf(f, "sql.Config{URL: %s, Dialect: %s, MaxOpenConns: %d, MaxIdleConns: %d, ConnMaxLifetime: %v, "+
		"Notify: %t, PurgeInterval: %v}", redactedURL(c.URL), c.Dialect, c.MaxOpenConns, c.MaxIdleConns,
		c.ConnMaxLifetime, c.notify(), c.PurgeInterval)
}

// notify is Notify with its default: on unless set off.
func (c Config) notify() bool { return c.Notify == nil || *c.Notify }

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
func readRetentions(get env.Lookup, config *Config) error {
	for _, r := range retentionFields(config) {
		d, ok, err := env.Duration(get, r.name)
		if err != nil {
			return err
		}
		if ok && d <= 0 {
			return fmt.Errorf("%s must be positive, got %s", r.name, snodra.DurationText(d))
		}
		if ok {
			*r.target = d
		}
	}
	return nil
}

// Store is the SQL message store. Construct it with New. Every reference to one Store is that
// store; do not copy the struct.
type Store struct {
	driver   Dialect
	db       *stdSQL.DB
	dsn      string
	pgConfig *pgx.ConnConfig
	settings Config
	notifier *notifier

	clockMu sync.RWMutex
	clock   func() time.Time

	// lockStep, when set by a test, is called at two points of Lock: "renewed" after its first
	// renewal missed, before the conditional take, and "taken" after the take matched but before
	// the transaction commits. Production leaves it nil.
	lockStep func(step string)

	closed atomic.Bool
}

// Compile-time checks: the store implements the message store and its lifecycle.
var (
	_ snodra.MessageStore      = (*Store)(nil)
	_ snodra.StoreLifecycle    = (*Store)(nil)
	_ snodra.RetentionReporter = (*Store)(nil)
)

// New creates the store over config.URL. It does not connect: [Store.InitSchema] or the first
// operation opens the pool, and a bad URL, driver or pool size fails here with
// snodra.ErrInvalid.
func New(config Config) (*Store, error) {
	if config.envErr != nil {
		return nil, config.envErr
	}
	url := strings.TrimSpace(config.URL)
	if url == "" {
		return nil, invalidf("needs a database URL (Config.URL, SNODRA_STORE_SQL_URL)")
	}
	driver := config.Dialect
	if driver == "" {
		switch {
		case strings.HasPrefix(strings.ToLower(url), "postgres://"),
			strings.HasPrefix(strings.ToLower(url), "postgresql://"):
			driver = PostgreSQL
		case strings.HasPrefix(strings.ToLower(url), "mysql://"):
			driver = MySQL
		default:
			// A native go-sql-driver/mysql DSN names a database and carries @tcp(...)/@unix(...).
			if parsed, err := mysql.ParseDSN(url); err == nil && parsed.DBName != "" {
				driver = MySQL
			} else {
				return nil, invalidf("cannot tell the database from the URL's scheme; set Config.Dialect to %q or %q (SNODRA_STORE_SQL_DIALECT)", PostgreSQL, MySQL)
			}
		}
	}
	settings := config
	if settings.MaxOpenConns == 0 {
		settings.MaxOpenConns = DefaultMaxOpenConns
	}
	if settings.MaxOpenConns < 2 {
		return nil, invalidf("needs a connection pool of at least 2 (MaxOpenConns has %d): a write that commits on its own inside the service's transaction takes a second connection", settings.MaxOpenConns)
	}
	if settings.MaxIdleConns == 0 {
		settings.MaxIdleConns = DefaultMaxIdleConns
	}
	if settings.MaxIdleConns < 0 {
		return nil, invalidf("needs a MaxIdleConns of at least 0, has %d", settings.MaxIdleConns)
	}
	if settings.ConnMaxLifetime == 0 {
		settings.ConnMaxLifetime = DefaultConnMaxLifetime
	}
	if settings.ConnMaxLifetime < 0 {
		return nil, invalidf("needs a ConnMaxLifetime of at least 0, has %v", settings.ConnMaxLifetime)
	}
	if settings.PurgeInterval == 0 {
		settings.PurgeInterval = DefaultPurgeInterval
	}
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
			return nil, invalidf("needs a %s (%s) of at least 0, has %s", retention.field, retention.name, snodra.DurationText(retention.value))
		}
	}
	settings.Dialect = driver
	notify := settings.notify()
	settings.Notify = &notify

	store := &Store{driver: driver, settings: settings}
	switch driver {
	case PostgreSQL:
		pgConfig, err := pgx.ParseConfig(url)
		if err != nil {
			return nil, invalidf("cannot read the PostgreSQL URL: %v", err)
		}
		db, err := stdSQL.Open("pgx", url)
		if err != nil {
			return nil, invalidf("cannot open the PostgreSQL pool: %v", err)
		}
		store.db = db
		store.dsn = url
		store.pgConfig = pgConfig
	case MySQL:
		dsn, err := mysqlDSN(url)
		if err != nil {
			return nil, err
		}
		db, err := stdSQL.Open("mysql", dsn)
		if err != nil {
			return nil, invalidf("cannot open the MySQL pool: %v", err)
		}
		store.db = db
		store.dsn = dsn
	default:
		return nil, invalidf("has an unknown dialect %q (Config.Dialect); it supports %q and %q", driver, PostgreSQL, MySQL)
	}
	store.db.SetMaxOpenConns(settings.MaxOpenConns)
	store.db.SetMaxIdleConns(settings.MaxIdleConns)
	store.db.SetConnMaxLifetime(settings.ConnMaxLifetime)
	store.clock = time.Now
	if driver == PostgreSQL && notify {
		store.notifier = newNotifier(store)
	}
	return store, nil
}

// mysqlDSN turns a mysql:// URL or a native go-sql-driver DSN into the DSN the driver reads,
// with times parsed into time.Time in UTC (the layout stores UTC instants).
func mysqlDSN(url string) (string, error) {
	var config *mysql.Config
	var err error
	if strings.HasPrefix(strings.ToLower(url), "mysql://") {
		config, err = mysqlURLConfig(url)
	} else {
		config, err = mysql.ParseDSN(url)
	}
	if err != nil {
		return "", invalidf("cannot read the MySQL URL: %v", err)
	}
	if config.DBName == "" {
		return "", invalidf("the MySQL URL names no database")
	}
	delete(config.Params, "parseTime")
	delete(config.Params, "loc")
	delete(config.Params, "multiStatements")
	config.ParseTime = true
	config.Loc = time.UTC
	config.MultiStatements = false
	// Matched rows, not changed rows: a conditional control write (a lock renewal, a release)
	// that finds its row succeeded even when the values it wrote are the ones already there, as
	// the reference's JDBC driver reports it.
	config.ClientFoundRows = true
	return config.FormatDSN(), nil
}

// Name returns the store's name: "postgres" or "mysql".
func (s *Store) Name() string {
	if s.driver == PostgreSQL {
		return NamePostgres
	}
	return NameMySQL
}

// DB is the connection pool the store uses. The service may begin its own transaction on it
// (BeginTx, at whatever isolation it needs) and bind it with [Store.WithTx]; the store closes the
// pool when [Store.Close] runs.
func (s *Store) DB() *stdSQL.DB { return s.db }

// Settings returns the store's normalized settings.
func (s *Store) Settings() Config { return s.settings }

// Retentions are the retentions that guard a lease of the core (snodra.RetentionReporter): the
// application refuses one that is not longer than its lease.
func (s *Store) Retentions() snodra.StoreRetentions {
	return snodra.StoreRetentions{ExternalCalls: s.settings.ExternalCallsRetention, SagasDispatch: s.settings.SagasDispatchRetention}
}

// UseClock sets the application's clock: what the store stamps the times it sets itself with (an
// outbox entry's sending, a claim's lease, a purge bound). A nil clock restores the wall clock.
// The clock must not call the store.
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

// Close closes the connection pool and stops the PostgreSQL listener. The store is not usable
// afterwards. Calling Close more than once is a no-op.
func (s *Store) Close() error {
	if s.closed.Swap(true) {
		return nil
	}
	if s.notifier != nil {
		s.notifier.stop()
	}
	if s.db != nil {
		return s.db.Close()
	}
	return nil
}

// Begin starts a transaction and returns a context that carries it: Outbox.Append and
// Processed.Record called with it join it. The transaction runs at the database's default
// isolation, as the service's own would.
func (s *Store) Begin(ctx context.Context) (context.Context, snodra.Tx, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, nil, storeError(err)
	}
	started := &storeTx{store: s, tx: tx}
	return snodra.WithTransaction(context.WithValue(ctx, storeTxKey{}, started), s), started, nil
}

// Outbox returns the outbox.
func (s *Store) Outbox() snodra.OutboxStore { return sqlOutbox{store: s} }

// Processed returns the processed-event markers.
func (s *Store) Processed() snodra.ProcessedStore { return sqlProcessed{store: s} }

// DeadLetters returns the dead-letter port, implemented on the shared dead-letter table.
func (s *Store) DeadLetters() snodra.DeadLetterStore { return sqlDeadLetters{store: s} }

// Control returns the processor-control port, implemented on the shared control table.
func (s *Store) Control() snodra.ProcessorControlStore { return sqlControl{store: s} }

// ExternalCalls returns the external-call port, implemented on the shared external-call table.
func (s *Store) ExternalCalls() snodra.ExternalCallStore { return sqlExternalCalls{store: s} }

// Sagas returns the saga ports, implemented on the shared saga, dispatch, deadline and failure
// tables and the processed-event markers.
func (s *Store) Sagas() snodra.SagaStores {
	return snodra.SagaStores{
		Sagas:     sqlSagaRepository{store: s},
		Dispatch:  sqlSagaDispatch{store: s},
		Deadlines: sqlSagaDeadlines{store: s},
		Failures:  sqlSagaFailures{store: s},
		Markers:   sqlSagaMarkers{store: s},
	}
}

// ---- transactions -------------------------------------------------------------------------------

type storeTxKey struct{}
type serviceTxKey struct{}
type serviceConnKey struct{}

// storeTx is a transaction Begin started. The context Begin returns carries it; Commit and
// Rollback end it, and a write after it ended runs in a short transaction of its own.
type storeTx struct {
	store *Store
	tx    *stdSQL.Tx
	mu    sync.Mutex
	ended atomic.Bool
}

// Commit writes the transaction, all or nothing.
func (t *storeTx) Commit(context.Context) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ended.Swap(true) {
		return nil
	}
	return storeError(t.tx.Commit())
}

// Rollback abandons the transaction; it never fails, and a transaction that ended already is a
// no-op.
func (t *storeTx) Rollback(context.Context) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ended.Swap(true) {
		return nil
	}
	_ = t.tx.Rollback()
	return nil
}

// WithTx binds the service's own *sql.Tx to ctx: an append or a marker recorded with the returned
// context joins that transaction, so the service's rows and the library's commit or roll back
// together. The transaction must be one on this store's database; the store does not commit or
// roll it back.
func (s *Store) WithTx(ctx context.Context, tx *stdSQL.Tx) context.Context {
	if tx == nil {
		return ctx
	}
	return snodra.WithTransaction(context.WithValue(ctx, serviceTxKey{}, tx), s)
}

// WithConn binds the service's own *sql.Conn to ctx: an append or a marker recorded with the
// returned context runs on that connection, so a transaction the service keeps open on it (BEGIN,
// then its writes, then COMMIT) commits the library's writes with it. Only those two writes use
// the connection: the outbox's claims and marks, the purge and the marker reads run on the store's
// pool as they always do. The store does not begin, commit or roll back anything on the
// connection. A connection that is closed or not in a transaction is the service's to manage; the
// store sends its write as it is.
func (s *Store) WithConn(ctx context.Context, conn *stdSQL.Conn) context.Context {
	if conn == nil {
		return ctx
	}
	return snodra.WithTransaction(context.WithValue(ctx, serviceConnKey{}, conn), s)
}

// Tx returns the *sql.Tx carried by ctx: the one [Store.Begin] started, or the service's own
// bound with [Store.WithTx]. ok is false for a plain context and for a context carrying only a
// service's *sql.Conn (the service has that connection already). A handler runs its own writes
// with it, so they commit with the library's:
//
//	tx, ok := store.Tx(ctx)
//	if !ok {
//		return errors.New("no message-store transaction in this context")
//	}
//	_, err := tx.ExecContext(ctx, "INSERT INTO orders (id) VALUES ($1)", order.ID)
func (s *Store) Tx(ctx context.Context) (*stdSQL.Tx, bool) {
	if started, ok := ctx.Value(storeTxKey{}).(*storeTx); ok {
		if started.store != s || started.ended.Load() {
			return nil, false
		}
		return started.tx, true
	}
	if serviceTx, ok := ctx.Value(serviceTxKey{}).(*stdSQL.Tx); ok && serviceTx != nil {
		return serviceTx, true
	}
	return nil, false
}

// executor is what a store call runs on: a pooled connection, a transaction, or a service's
// connection.
type executor interface {
	ExecContext(ctx context.Context, query string, args ...any) (stdSQL.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*stdSQL.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *stdSQL.Row
}

// scope returns where a store call runs: the context's transaction or connection when it carries
// one of this store's, else a short transaction of its own (whose commit or rollback finish
// runs).
func (s *Store) scope(ctx context.Context) (executor, func(error) error, error) {
	if snodra.ForeignTransaction(ctx, s) {
		return nil, nil, invalidf("was given another message store's transaction")
	}
	if started, ok := ctx.Value(storeTxKey{}).(*storeTx); ok {
		if started.store != s {
			return nil, nil, invalidf("was given another SQL message store's transaction")
		}
		if !started.ended.Load() {
			return started.tx, noFinish, nil
		}
		// The transaction ended: what is written now commits on its own.
	}
	if serviceTx, ok := ctx.Value(serviceTxKey{}).(*stdSQL.Tx); ok && serviceTx != nil {
		return serviceTx, noFinish, nil
	}
	if serviceConn, ok := ctx.Value(serviceConnKey{}).(*stdSQL.Conn); ok && serviceConn != nil {
		return serviceConn, noFinish, nil
	}
	tx, err := s.beginOwn(ctx)
	if err != nil {
		return nil, nil, err
	}
	return tx, func(result error) error {
		return finishOwn(tx, result)
	}, nil
}

// noFinish is the finish of a joined transaction: the caller ends it, and the statement's error
// stays the call's error.
func noFinish(err error) error { return err }

// finishOwn commits the store's own transaction on success, else rolls it back; a failed commit
// is the failure.
func finishOwn(tx *stdSQL.Tx, result error) error {
	if result == nil {
		return storeError(tx.Commit())
	}
	_ = tx.Rollback()
	return result
}

// beginOwn starts a transaction of the store's own, at READ COMMITTED: on MySQL a locking read at
// REPEATABLE READ keeps every row it scanned locked, so one relay's claim would hide the rows
// another holds from that relay's own SKIP LOCKED claim.
func (s *Store) beginOwn(ctx context.Context) (*stdSQL.Tx, error) {
	tx, err := s.db.BeginTx(ctx, &stdSQL.TxOptions{Isolation: stdSQL.LevelReadCommitted})
	if err != nil {
		return nil, storeError(err)
	}
	return tx, nil
}

// driverName is the database/sql driver's name.
func (s *Store) driverName() string {
	if s.driver == PostgreSQL {
		return "pgx"
	}
	return "mysql"
}

// quoteIdentifier quotes a database name for the test helpers and the schema messages.
func quoteIdentifier(driver Dialect, name string) string {
	if driver == MySQL {
		return "`" + strings.ReplaceAll(name, "`", "``") + "`"
	}
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// mysqlURLConfig reads a mysql:// URL as the driver's config: user:password@host:port/database
// and the query parameters as DSN parameters.
func mysqlURLConfig(raw string) (*mysql.Config, error) {
	parsed, err := url.Parse(raw)
	if err != nil {
		return nil, err
	}
	config := mysql.NewConfig()
	config.Net = "tcp"
	config.Addr = parsed.Host
	if parsed.Port() == "" {
		config.Addr = net.JoinHostPort(parsed.Hostname(), "3306")
	}
	if parsed.User != nil {
		config.User = parsed.User.Username()
		if password, ok := parsed.User.Password(); ok {
			config.Passwd = password
		}
	}
	database, err := url.PathUnescape(strings.TrimPrefix(parsed.Path, "/"))
	if err != nil {
		return nil, err
	}
	if database == "" {
		return nil, errors.New("the MySQL URL names no database")
	}
	config.DBName = database
	config.Params = make(map[string]string, len(parsed.Query()))
	for name, values := range parsed.Query() {
		if len(values) > 0 {
			config.Params[name] = values[0]
		}
	}
	return config, nil
}

// bind turns the store's '?' placeholders into PostgreSQL's numbered ones; MySQL keeps '?
// placeholders. No statement has a literal question mark.
func (s *Store) bind(query string) string {
	if s.driver != PostgreSQL {
		return query
	}
	var bound strings.Builder
	bound.Grow(len(query) + 8)
	number := 0
	for _, c := range query {
		if c == '?' {
			number++
			bound.WriteByte('$')
			bound.WriteString(strconv.Itoa(number))
			continue
		}
		bound.WriteRune(c)
	}
	return bound.String()
}

// jsonType is the column type a JSON value is cast to.
func (s *Store) jsonType() string {
	if s.driver == PostgreSQL {
		return "jsonb"
	}
	return "JSON"
}

// textType is the type a JSON column is read as text.
func (s *Store) textType() string {
	if s.driver == PostgreSQL {
		return "TEXT"
	}
	return "CHAR"
}

// ownUpdate runs one statement in a transaction of its own at READ COMMITTED, and commits it.
func (s *Store) ownUpdate(ctx context.Context, query string, args ...any) error {
	tx, err := s.beginOwn(ctx)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, s.bind(query), args...); err != nil {
		_ = tx.Rollback()
		return storeError(err)
	}
	return storeError(tx.Commit())
}
