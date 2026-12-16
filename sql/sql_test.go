package sql

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	snodra "github.com/snodra/snodra-messaging-go"
)

func TestNewValidatesTheConfiguration(t *testing.T) {
	cases := []struct {
		name   string
		config Config
	}{
		{"no URL", Config{}},
		{"unknown scheme", Config{URL: "oracle://host/db"}},
		{"one connection", Config{URL: "postgres://user:password@127.0.0.1:1/db", MaxOpenConns: 1}},
		{"negative idle", Config{URL: "postgres://user:password@127.0.0.1:1/db", MaxIdleConns: -1}},
		{"negative lifetime", Config{URL: "postgres://user:password@127.0.0.1:1/db", ConnMaxLifetime: -time.Second}},
		{"negative retention", Config{URL: "postgres://user:password@127.0.0.1:1/db", OutboxRetention: -time.Second}},
		{"MySQL without a database", Config{URL: "mysql://root@127.0.0.1:3306"}},
	}
	for _, c := range cases {
		store, err := New(c.config)
		if err == nil {
			_ = store.Close()
			t.Fatalf("%s was accepted", c.name)
		}
		if !errors.Is(err, snodra.ErrInvalid) {
			t.Fatalf("%s: %v, want ErrInvalid", c.name, err)
		}
	}
}

func TestNewNamesTheStoreAndFillsTheDefaults(t *testing.T) {
	for _, c := range []struct {
		url  string
		name string
	}{
		{"postgres://user:password@127.0.0.1:1/db", NamePostgres},
		{"postgresql://user:password@127.0.0.1:1/db", NamePostgres},
		{"mysql://root:secret@127.0.0.1:3306/db", NameMySQL},
		{"root:secret@tcp(127.0.0.1:3306)/db", NameMySQL},
	} {
		store, err := New(Config{URL: c.url})
		if err != nil {
			t.Fatalf("%s: %v", c.url, err)
		}
		if got := store.Name(); got != c.name {
			t.Fatalf("%s: name %q, want %q", c.url, got, c.name)
		}
		settings := store.Settings()
		if want := map[string]Dialect{NamePostgres: PostgreSQL, NameMySQL: MySQL}[c.name]; settings.Dialect != want {
			t.Fatalf("%s: settings dialect %q, want %q", c.url, settings.Dialect, want)
		}
		if settings.Notify == nil || !*settings.Notify {
			t.Fatalf("%s: notify is off by default", c.url)
		}
		if settings.MaxOpenConns != DefaultMaxOpenConns || settings.MaxIdleConns != DefaultMaxIdleConns {
			t.Fatalf("%s: pool %d/%d", c.url, settings.MaxOpenConns, settings.MaxIdleConns)
		}
		if settings.PurgeInterval != DefaultPurgeInterval {
			t.Fatalf("%s: purge interval %v", c.url, settings.PurgeInterval)
		}
		if settings.OutboxRetention != DefaultOutboxRetention {
			t.Fatalf("%s: outbox retention %v", c.url, settings.OutboxRetention)
		}
		if store.DB() == nil {
			t.Fatalf("%s: no pool", c.url)
		}
		if err := store.Close(); err != nil {
			t.Fatalf("%s: close: %v", c.url, err)
		}
		if err := store.Close(); err != nil {
			t.Fatalf("%s: closing twice: %v", c.url, err)
		}
	}
}

func TestAnExplicitDialectIsHonoured(t *testing.T) {
	if _, err := New(Config{URL: "mysql://root@127.0.0.1:3306/db", Dialect: PostgreSQL}); err == nil {
		t.Fatal("a MySQL URL with the PostgreSQL dialect was accepted")
	}
	store, err := New(Config{URL: "root@tcp(127.0.0.1:3306)/db", Dialect: MySQL})
	if err != nil {
		t.Fatal(err)
	}
	_ = store.Close()
}

func TestFromEnvReadsTheSQLSettings(t *testing.T) {
	t.Setenv("SNODRA_STORE_SQL_URL", "postgres://user:password@127.0.0.1:1/db")
	t.Setenv("SNODRA_STORE_SQL_DIALECT", "PostgreSQL")
	t.Setenv("SNODRA_STORE_SQL_NOTIFY", "off")
	t.Setenv("SNODRA_STORE_SQL_PURGE_INTERVAL_MS", "0")
	config := FromEnv()
	if config.URL != "postgres://user:password@127.0.0.1:1/db" || config.Dialect != PostgreSQL {
		t.Fatalf("FromEnv: %+v", config)
	}
	if config.Notify == nil || *config.Notify {
		t.Fatal("notify was not turned off")
	}
	if config.PurgeInterval >= 0 {
		t.Fatalf("the purge interval is %v, want it off", config.PurgeInterval)
	}
	store, err := New(config)
	if err != nil {
		t.Fatal(err)
	}
	if store.notifier != nil {
		t.Fatal("a notifying listener was created with notifications off")
	}
	_ = store.Close()
}

func TestMySQLOnAppendRegistersNothing(t *testing.T) {
	store, err := New(Config{URL: "mysql://root@127.0.0.1:3306/db"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	called := false
	cancel := store.Outbox().OnAppend(func() { called = true })
	cancel()
	cancel()
	if called {
		t.Fatal("MySQL woke a relay without a notification")
	}
	if store.listens() != 0 {
		t.Fatal("MySQL opened a listener")
	}
}

func TestWithTxAndWithConnIgnoreNil(t *testing.T) {
	store, err := New(Config{URL: "postgres://user:password@127.0.0.1:1/db"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	ctx := context.Background()
	if got := store.WithTx(ctx, nil); got != ctx {
		t.Fatal("WithTx(nil) returned a new context")
	}
	if got := store.WithConn(ctx, nil); got != ctx {
		t.Fatal("WithConn(nil) returned a new context")
	}
}

// With the purge off, Background has nothing to run and waits for the app to end.
func TestBackgroundWithThePurgeOffWaitsForTheContext(t *testing.T) {
	store, err := New(Config{URL: "postgres://user:password@127.0.0.1:1/db", PurgeInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	done := make(chan error, 1)
	go func() { done <- store.Background(ctx) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("background: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("background did not return after the context ended")
	}
}

// A listener never starts after Close: registering after the notifier stopped, or after a fresh
// store closed, is a no-op, and its cancel is safe to call.
func TestAListenerDoesNotStartAfterClose(t *testing.T) {
	newStore := func() *Store {
		t.Helper()
		store, err := New(Config{URL: "postgres://user:password@127.0.0.1:1/db"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		return store
	}
	add := func(what string, store *Store, register func(func()) func()) {
		t.Helper()
		called := false
		cancel := register(func() { called = true })
		store.notifier.mu.Lock()
		running := store.notifier.cancel != nil
		_, registered := store.notifier.wakers[0]
		store.notifier.mu.Unlock()
		if running || registered {
			t.Fatalf("%s: a listener was started after the store stopped", what)
		}
		cancel()
		cancel()
		store.notifier.wakeAll()
		if called {
			t.Fatalf("%s: a wake registered after the store stopped was called", what)
		}
	}
	stopped := newStore()
	stopped.notifier.stop()
	add("stopped", stopped, stopped.notifier.register)

	closed := newStore()
	if err := closed.Close(); err != nil {
		t.Fatal(err)
	}
	add("closed", closed, closed.Outbox().OnAppend)
}

// A transaction of another SQL store in the context is refused, never run on this store's pool.
func TestAnotherStoresTransactionIsRefused(t *testing.T) {
	first, err := New(Config{URL: "postgres://user:password@127.0.0.1:1/db"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = first.Close() }()
	second, err := New(Config{URL: "postgres://user:password@127.0.0.1:1/db"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = second.Close() }()
	ctx := context.WithValue(context.Background(), storeTxKey{}, &storeTx{store: first})
	if err := second.Outbox().Append(ctx, testEntry("conformance.Foreign", time.Now(), 1)); !errors.Is(err, snodra.ErrInvalid) {
		t.Fatalf("append with another store's transaction: %v, want ErrInvalid", err)
	}
	if _, err := second.Processed().Record(ctx, testMarker()); !errors.Is(err, snodra.ErrInvalid) {
		t.Fatalf("record with another store's transaction: %v, want ErrInvalid", err)
	}
}

func TestClosingTwiceIsANoOp(t *testing.T) {
	store, err := New(Config{URL: "postgres://user:password@127.0.0.1:1/db"})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
}

// The MySQL DSN keeps matched-row semantics: a conditional control write (a lock renewal, a
// release) that finds its row succeeded even when it wrote the values already there.
func TestMySQLDSNKeepsMatchedRowSemantics(t *testing.T) {
	dsn, err := mysqlDSN("mysql://user:password@127.0.0.1:3306/orders")
	if err != nil {
		t.Fatalf("mysql DSN: %v", err)
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatalf("parse the DSN: %v", err)
	}
	if !config.ClientFoundRows {
		t.Fatal("the MySQL DSN reports changed rows, not matched rows")
	}
	if !config.ParseTime {
		t.Fatal("the MySQL DSN does not parse times")
	}
}

// The retentions are read from the variables every library reads; a value that is not a
// positive number of milliseconds fails New, naming the variable.
func TestTheRetentionVariablesAreRead(t *testing.T) {
	t.Setenv("SNODRA_STORE_SQL_URL", "postgres://user:password@127.0.0.1:1/db")
	defaults := map[string]time.Duration{}
	store, err := New(FromEnv())
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range retentionVariables(store.settings) {
		defaults[c.name] = c.value
	}
	_ = store.Close()
	for name, want := range map[string]time.Duration{
		"SNODRA_OUTBOX_RETENTION_MS":         DefaultOutboxRetention,
		"SNODRA_IDEMPOTENCY_RETENTION_MS":    DefaultIdempotencyRetention,
		"SNODRA_EXTERNAL_CALLS_RETENTION_MS": DefaultExternalCallsRetention,
		"SNODRA_SAGAS_ENDED_RETENTION_MS":    DefaultSagasEndedRetention,
		"SNODRA_SAGAS_DISPATCH_RETENTION_MS": DefaultSagasDispatchRetention,
		"SNODRA_SAGAS_FAILED_RETENTION_MS":   DefaultSagasFailedRetention,
		"SNODRA_DEADLINES_RETENTION_MS":      DefaultDeadlinesRetention,
	} {
		t.Run(name, func(t *testing.T) {
			if defaults[name] != want {
				t.Fatalf("the default: %v, want %v", defaults[name], want)
			}
			t.Setenv(name, "90000")
			store, err := New(FromEnv())
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = store.Close() }()
			for _, c := range retentionVariables(store.settings) {
				if c.name == name && c.value != 90*time.Second {
					t.Fatalf("%s: %v, want 90s", name, c.value)
				}
			}
			for _, invalid := range []string{"0", "-1", "a week"} {
				t.Setenv(name, invalid)
				if _, err := New(FromEnv()); !errors.Is(err, snodra.ErrInvalid) || !strings.Contains(err.Error(), name) {
					t.Fatalf("%s=%s: got %v, want ErrInvalid naming it", name, invalid, err)
				}
			}
		})
	}
}

// A driver, notify flag or purge interval that FromEnv cannot read fails New, naming the
// variable; 0 still turns the purge off.
func TestFromEnvRefusesWhatItCannotRead(t *testing.T) {
	t.Setenv("SNODRA_STORE_SQL_URL", "postgres://user:password@127.0.0.1:1/db")
	for name, values := range map[string][]string{
		"SNODRA_STORE_SQL_DIALECT":           {"oracle", "postgres"},
		"SNODRA_STORE_SQL_PURGE_INTERVAL":    {"PT1M", "1.5s"},
		"SNODRA_STORE_SQL_NOTIFY":            {"maybe"},
		"SNODRA_STORE_SQL_PURGE_INTERVAL_MS": {"soon", "-1"},
	} {
		for _, value := range values {
			t.Run(name+"="+value, func(t *testing.T) {
				t.Setenv(name, value)
				if _, err := New(FromEnv()); !errors.Is(err, snodra.ErrInvalid) || !strings.Contains(err.Error(), name) {
					t.Fatalf("got %v, want ErrInvalid naming %s", err, name)
				}
			})
		}
	}
	t.Setenv("SNODRA_STORE_SQL_NOTIFY", "yes")
	t.Setenv("SNODRA_STORE_SQL_PURGE_INTERVAL_MS", "0")
	config := FromEnv()
	if config.Notify == nil || !*config.Notify || config.PurgeInterval >= 0 {
		t.Fatalf("notify on and the purge off: %v", config)
	}
}

// A printed or logged Config shows at most the URL's scheme: any other part may carry a secret
// (credentials, a password parameter, a key/value DSN), so none is printed.
func TestAConfigNeverShowsWhatTheURLCouldHide(t *testing.T) {
	for _, c := range []struct {
		url, secret, want string
	}{
		{"postgres://orders:zz-secret@db:5432/orders", "zz-secret", "postgres://<hidden>"},
		{"postgres://db/orders?password=zz-secret", "zz-secret", "postgres://<hidden>"},
		{"postgres:///orders?host=/run/postgresql&password=zz-secret", "zz-secret", "postgres://<hidden>"},
		{"mongodb://db/?tlsCertificateKeyFilePassword=zz-secret", "zz-secret", "mongodb://<hidden>"},
		{"postgres://orders:zz/secret@db/orders", "secret@db", "postgres://<hidden>"},
		{"orders:zz-secret@tcp(db:3306)/orders?p=http://a", "zz-secret", "<hidden>"},
		{"host=db user=orders password=zz-secret", "zz-secret", "<hidden>"},
		{"mysql://orders:p@ss-zz@db:3306/orders", "ss-zz", "mysql://<hidden>"},
		{"postgres://orders:p%40ss-zz@db/orders", "ss-zz", "postgres://<hidden>"},
		{"postgres://db:5432/orders", "db:5432", "postgres://<hidden>"},
		{"orders@unix(/run/mysqld/mysqld.sock)/orders", "mysqld.sock", "<hidden>"},
		{"orders:zz-secret@unix(/run/mysqld/mysqld.sock)/orders", "zz-secret", "<hidden>"},
		{"", "", ""},
		{"://zz-secret", "zz-secret", "<hidden>"},
		{"user@host://zz-secret", "zz-secret", "<hidden>"},
	} {
		if got := redactedURL(c.url); got != c.want {
			t.Errorf("redactedURL(%q) = %q, want %q", c.url, got, c.want)
		}
		if c.secret == "" {
			continue
		}
		config := Config{URL: c.url}
		var jsonLog, textLog bytes.Buffer
		slog.New(slog.NewJSONHandler(&jsonLog, nil)).Info("store", "config", config)
		slog.New(slog.NewTextHandler(&textLog, nil)).Info("store", "config", config)
		for _, out := range []string{fmt.Sprintf("%v", config), fmt.Sprintf("%+v", config), fmt.Sprintf("%#v", config),
			fmt.Sprintf("%s", config), jsonLog.String(), textLog.String()} {
			if strings.Contains(out, c.secret) {
				t.Errorf("%q: the output shows %q: %s", c.url, c.secret, out)
			}
		}
	}
}

// The old SNODRA_STORE_SQL_DRIVER is refused naming its replacement, alone or beside it; a
// duration in both forms is refused naming both; the unit form is read; a blank variable is unset.
func TestTheSQLVariablesFollowTheSharedRules(t *testing.T) {
	t.Setenv("SNODRA_STORE_SQL_URL", "postgres://user:password@127.0.0.1:1/db")
	t.Setenv("SNODRA_STORE_SQL_DRIVER", "postgres")
	wantEnvRefused(t, "SNODRA_STORE_SQL_DRIVER", "SNODRA_STORE_SQL_DIALECT")
	t.Setenv("SNODRA_STORE_SQL_DIALECT", "postgresql")
	wantEnvRefused(t, "SNODRA_STORE_SQL_DRIVER", "SNODRA_STORE_SQL_DIALECT")
	t.Setenv("SNODRA_STORE_SQL_DRIVER", "")

	t.Setenv("SNODRA_STORE_SQL_PURGE_INTERVAL", "2m")
	t.Setenv("SNODRA_OUTBOX_RETENTION", "3d")
	t.Setenv("SNODRA_STORE_SQL_NOTIFY", " ")
	config := FromEnv()
	if config.PurgeInterval != 2*time.Minute || config.OutboxRetention != 72*time.Hour || config.Notify != nil {
		t.Fatalf("FromEnv: %v %v %v", config.PurgeInterval, config.OutboxRetention, config.Notify)
	}
	t.Setenv("SNODRA_OUTBOX_RETENTION_MS", "259200000")
	wantEnvRefused(t, "SNODRA_OUTBOX_RETENTION_MS", "SNODRA_OUTBOX_RETENTION ")
}

// wantEnvRefused asserts that New(FromEnv()) fails with ErrInvalid naming every one of names.
func wantEnvRefused(t *testing.T, names ...string) {
	t.Helper()
	_, err := New(FromEnv())
	if !errors.Is(err, snodra.ErrInvalid) {
		t.Fatalf("got %v, want ErrInvalid", err)
	}
	for _, name := range names {
		if !strings.Contains(err.Error(), name) {
			t.Fatalf("got %v, want it to name %s", err, name)
		}
	}
}

// Notify is on unless the code turns it off: a Config without it notifies.
func TestNotifyIsOnByDefault(t *testing.T) {
	store, err := New(Config{URL: "postgres://user:password@127.0.0.1:1/db"})
	if err != nil {
		t.Fatal(err)
	}
	if store.notifier == nil {
		t.Fatal("no listener without Notify set")
	}
	_ = store.Close()
	store, err = New(Config{URL: "postgres://user:password@127.0.0.1:1/db", Notify: new(false)})
	if err != nil {
		t.Fatal(err)
	}
	if store.notifier != nil {
		t.Fatal("a listener with Notify off")
	}
	_ = store.Close()
}

// B3: the store reports the retentions that guard the core's leases, and the application refuses
// one that is not longer than its lease.
func TestARetentionNotLongerThanItsLeaseFailsTheApplication(t *testing.T) {
	store, err := New(Config{URL: "postgres://user@127.0.0.1:5432/db", ExternalCallsRetention: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if got := store.Retentions(); got.ExternalCalls != time.Minute || got.SagasDispatch != DefaultSagasDispatchRetention {
		t.Fatalf("retentions: %+v", got)
	}
	_, err = snodra.New(snodra.ServiceName("orders-service"), snodra.HubAddress("h:7000"), snodra.WithStore(store))
	if err == nil || !strings.Contains(err.Error(), "SNODRA_EXTERNAL_CALLS_RETENTION_MS must be longer than SNODRA_EXTERNAL_CALLS_LEASE_MS") {
		t.Fatalf("%v", err)
	}
}

// A transaction of another message store, of any implementation, is refused through the core's
// shared marker, before anything is written.
func TestAnotherImplementationsTransactionIsRefused(t *testing.T) {
	store, err := New(Config{URL: "postgres://user@127.0.0.1:1/db"})
	if err != nil {
		t.Fatal(err)
	}
	memory := snodra.NewMemoryMessageStore()
	txctx, tx, err := memory.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(txctx) }()
	err = store.Outbox().Append(txctx, snodra.OutboxEntry{ID: "e-1", Type: "x.Y", Payload: []byte(`{}`)})
	if !errors.Is(err, snodra.ErrInvalid) || !strings.Contains(err.Error(), "another message store's transaction") {
		t.Fatalf("%v", err)
	}
}

// B16: a PostgreSQL purge batch deletes a row only if it still matches the condition at the
// moment of the delete: the condition is repeated outside the subquery that chose the batch.
// MySQL's DELETE ... WHERE condition LIMIT n has it already.
func TestAPurgeBatchRechecksItsConditionAtDeleteTime(t *testing.T) {
	is := func(got, want string) {
		t.Helper()
		if got != want {
			t.Fatalf("got  %s\nwant %s", got, want)
		}
	}
	is(purgeQuery(PostgreSQL, "snodra_external_calls", "id_hash", "updated_at < ?"),
		"DELETE FROM snodra_external_calls WHERE id_hash IN (SELECT id_hash FROM snodra_external_calls WHERE updated_at < ? LIMIT 1000) AND updated_at < ?")
	is(purgeQuery(MySQL, "snodra_external_calls", "id_hash", "updated_at < ?"),
		"DELETE FROM snodra_external_calls WHERE updated_at < ? LIMIT 1000")
}
