package tursonative

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"unsafe"

	"github.com/ebitengine/purego"
	tursoLibs "github.com/tursodatabase/turso-go-platform-libs"
	turso "turso.tech/database/tursogo"
)

// TxMode selects the SQL BEGIN statement used by a pooled SharedDB connection.
type TxMode uint8

const (
	// TxModeDefault uses standard BEGIN (snapshot / deferred).
	TxModeDefault TxMode = iota
	// TxModeConcurrent uses BEGIN CONCURRENT (optimistic MVCC multi-writer).
	TxModeConcurrent
	// TxModeImmediate uses BEGIN IMMEDIATE.
	TxModeImmediate
)

type txModeContextKey struct{}

// WithConcurrentTx returns a child context that instructs SharedDB pooled
// connections to begin transactions with BEGIN CONCURRENT.
func WithConcurrentTx(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, txModeContextKey{}, TxModeConcurrent)
}

// WithImmediateTx returns a child context that instructs SharedDB pooled
// connections to begin transactions with BEGIN IMMEDIATE.
func WithImmediateTx(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, txModeContextKey{}, TxModeImmediate)
}

// TxModeFromContext returns the TxMode stored in ctx, or TxModeDefault.
func TxModeFromContext(ctx context.Context) TxMode {
	if ctx == nil {
		return TxModeDefault
	}
	if mode, ok := ctx.Value(txModeContextKey{}).(TxMode); ok {
		return mode
	}
	return TxModeDefault
}

// tursoDatabaseConfig matches sdk-kit/src/bindings.rs:turso_database_config_t
// and tursogo@v0.8.4/bindings_db.go:turso_database_config_t identically.
type tursoDatabaseConfig struct {
	asyncIO              uint64
	path                 uintptr
	experimentalFeatures uintptr
	vfs                  uintptr
	encryptionCipher     uintptr
	encryptionHexkey     uintptr
	pageCodec            uintptr
	openFlags            uint32
}

var (
	sharedLibOnce sync.Once
	sharedLibErr  error

	c_turso_database_new                   func(config *tursoDatabaseConfig, database *turso.TursoDatabase, errorOptOut **byte) int32
	c_turso_database_open                  func(database turso.TursoDatabase, errorOptOut **byte) int32
	c_turso_database_connect               func(self turso.TursoDatabase, connection *turso.TursoConnection, errorOptOut **byte) int32
	c_turso_database_deinit                func(self turso.TursoDatabase)
	c_turso_connection_set_busy_timeout_ms func(self turso.TursoConnection, timeoutMs int64)
	c_turso_connection_get_autocommit      func(self turso.TursoConnection) bool
	c_turso_str_deinit                     func(self uintptr)
)

func ensureSharedSymbols() error {
	if err := Initialize(); err != nil {
		return err
	}
	sharedLibOnce.Do(func() {
		lib, err := tursoLibs.LoadTursoLibrary(tursoLibs.LoadTursoLibraryConfig{
			LoadStrategy: tursoLibs.SystemLibraryLoadStrategy,
		})
		if err != nil {
			sharedLibErr = fmt.Errorf("load native Turso library symbols: %w", err)
			return
		}
		purego.RegisterLibFunc(&c_turso_database_new, lib, "turso_database_new")
		purego.RegisterLibFunc(&c_turso_database_open, lib, "turso_database_open")
		purego.RegisterLibFunc(&c_turso_database_connect, lib, "turso_database_connect")
		purego.RegisterLibFunc(&c_turso_database_deinit, lib, "turso_database_deinit")
		purego.RegisterLibFunc(&c_turso_connection_set_busy_timeout_ms, lib, "turso_connection_set_busy_timeout_ms")
		purego.RegisterLibFunc(&c_turso_connection_get_autocommit, lib, "turso_connection_get_autocommit")
		purego.RegisterLibFunc(&c_turso_str_deinit, lib, "turso_str_deinit")
	})
	return sharedLibErr
}

func makeCStringBytes(s string) ([]byte, uintptr) {
	if s == "" {
		return nil, 0
	}
	b := make([]byte, 0, len(s)+1)
	b = append(b, s...)
	b = append(b, 0)
	return b, uintptr(unsafe.Pointer(&b[0]))
}

func decodeAndFreeCString(p *byte) string {
	if p == nil {
		return ""
	}
	var n int
	for *(*byte)(unsafe.Add(unsafe.Pointer(p), n)) != 0 {
		n++
	}
	s := string(unsafe.Slice(p, n))
	c_turso_str_deinit(uintptr(unsafe.Pointer(p)))
	return s
}

func mapStatusError(status int32, errPtr *byte) error {
	msg := decodeAndFreeCString(errPtr)
	var base error
	switch turso.TursoStatusCode(status) {
	case turso.TURSO_BUSY:
		base = turso.ErrTursoBusy
	case turso.TURSO_INTERRUPT:
		base = turso.ErrTursoInterrupt
	case turso.TURSO_ERROR:
		base = turso.ErrTursoGeneric
	case turso.TURSO_MISUSE:
		base = turso.ErrTursoMisuse
	case turso.TURSO_CONSTRAINT:
		base = turso.ErrTursoConstraint
	case turso.TURSO_READONLY:
		base = turso.ErrTursoReadOnly
	case turso.TURSO_DATABASE_FULL:
		base = turso.ErrTursoDatabaseFull
	case turso.TURSO_NOTADB:
		base = turso.ErrTursoNotADb
	case turso.TURSO_CORRUPT:
		base = turso.ErrTursoCorrupt
	default:
		base = turso.ErrTursoGeneric
	}
	if msg != "" {
		return fmt.Errorf("%w: %s", base, msg)
	}
	return base
}

// SharedDBOption configures OpenSharedDB.
type SharedDBOption func(*sharedDBOptions)

type sharedDBOptions struct {
	busyTimeoutMs int
	initPragmas   []string
}

// WithBusyTimeout sets the per-connection busy timeout in milliseconds.
// Zero uses turso.DefaultBusyTimeout (5000ms); negative disables it.
func WithBusyTimeout(ms int) SharedDBOption {
	return func(o *sharedDBOptions) {
		o.busyTimeoutMs = ms
	}
}

// WithInitPragmas specifies SQL statements (e.g. "PRAGMA foreign_keys = ON")
// executed on every new connection checked out from SharedDB.
func WithInitPragmas(pragmas ...string) SharedDBOption {
	return func(o *sharedDBOptions) {
		for _, p := range pragmas {
			if strings.TrimSpace(p) != "" {
				o.initPragmas = append(o.initPragmas, p)
			}
		}
	}
}

// SharedDB holds a single open Turso Database handle so multiple pooled *sql.DB
// connections share one in-process pager, WAL/MVCC state, and file lock.
type SharedDB struct {
	mu            sync.Mutex
	db            turso.TursoDatabase
	busyTimeoutMs int
	initPragmas   []string
	activeConns   int64
	closed        bool
}

// OpenSharedDB initializes the native Turso library and opens one shared
// TursoDatabase handle at path with experimentalFeatures enabled.
// An empty experimentalFeatures defaults to "index_method".
func OpenSharedDB(path, experimentalFeatures string, opts ...SharedDBOption) (*SharedDB, error) {
	if err := ensureSharedSymbols(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(experimentalFeatures) == "" {
		experimentalFeatures = "index_method"
	}
	options := sharedDBOptions{
		busyTimeoutMs: turso.DefaultBusyTimeout,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&options)
		}
	}

	var cfg tursoDatabaseConfig
	var pathBytes, expBytes []byte
	pathBytes, cfg.path = makeCStringBytes(path)
	expBytes, cfg.experimentalFeatures = makeCStringBytes(experimentalFeatures)

	var db turso.TursoDatabase
	var errPtr *byte
	status := c_turso_database_new(&cfg, &db, &errPtr)
	runtime.KeepAlive(pathBytes)
	runtime.KeepAlive(expBytes)
	if status != int32(turso.TURSO_OK) {
		return nil, mapStatusError(status, errPtr)
	}

	var openErrPtr *byte
	openStatus := c_turso_database_open(db, &openErrPtr)
	if openStatus != int32(turso.TURSO_OK) {
		c_turso_database_deinit(db)
		return nil, mapStatusError(openStatus, openErrPtr)
	}

	timeout := options.busyTimeoutMs
	if timeout == 0 {
		timeout = turso.DefaultBusyTimeout
	} else if timeout < 0 {
		timeout = 0
	}

	return &SharedDB{
		db:            db,
		busyTimeoutMs: timeout,
		initPragmas:   append([]string(nil), options.initPragmas...),
	}, nil
}

// Connector returns a database/sql/driver.Connector backed by this SharedDB.
func (s *SharedDB) Connector() driver.Connector {
	return &sharedConnector{shared: s}
}

// OpenSQLDB opens a *sql.DB pool sharing this SharedDB handle.
func (s *SharedDB) OpenSQLDB(maxOpen, maxIdle int) *sql.DB {
	db := sql.OpenDB(s.Connector())
	if maxOpen > 0 {
		db.SetMaxOpenConns(maxOpen)
	}
	if maxIdle >= 0 {
		db.SetMaxIdleConns(maxIdle)
	}
	db.SetConnMaxLifetime(0)
	return db
}

// Close marks SharedDB closed and deinits the underlying TursoDatabase once
// all active connections have closed.
func (s *SharedDB) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.activeConns == 0 && s.db != nil {
		c_turso_database_deinit(s.db)
		s.db = nil
	}
	return nil
}

func (s *SharedDB) releaseConn() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.activeConns > 0 {
		s.activeConns--
	}
	if s.closed && s.activeConns == 0 && s.db != nil {
		c_turso_database_deinit(s.db)
		s.db = nil
	}
}

func (s *SharedDB) connect(ctx context.Context) (driver.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	if s.closed || s.db == nil {
		s.mu.Unlock()
		return nil, turso.ErrTursoConnClosed
	}
	var rawConn turso.TursoConnection
	var errPtr *byte
	status := c_turso_database_connect(s.db, &rawConn, &errPtr)
	if status != int32(turso.TURSO_OK) {
		s.mu.Unlock()
		return nil, mapStatusError(status, errPtr)
	}
	s.activeConns++
	busyMs := s.busyTimeoutMs
	pragmas := s.initPragmas
	s.mu.Unlock()

	if busyMs > 0 {
		c_turso_connection_set_busy_timeout_ms(rawConn, int64(busyMs))
	}
	var inner driver.Conn = turso.NewConnection(rawConn, nil)
	sc := &sharedConn{
		shared:  s,
		rawConn: rawConn,
		inner:   inner,
		execer:  inner.(driver.ExecerContext),
		queryer: inner.(driver.QueryerContext),
		prep:    inner.(driver.ConnPrepareContext),
		pinger:  inner.(driver.Pinger),
	}
	for _, pragma := range pragmas {
		if _, err := sc.execer.ExecContext(ctx, pragma, nil); err != nil {
			_ = sc.Close()
			return nil, fmt.Errorf("init pragma %q: %w", pragma, err)
		}
	}
	return sc, nil
}

type sharedConnector struct {
	shared *SharedDB
}

func (c *sharedConnector) Connect(ctx context.Context) (driver.Conn, error) {
	return c.shared.connect(ctx)
}

func (c *sharedConnector) Driver() driver.Driver {
	return sharedDriver{}
}

type sharedDriver struct{}

func (sharedDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("tursonative: sharedDriver does not support DSN Open; use SharedDB.Connector")
}

type sharedConn struct {
	shared  *SharedDB
	rawConn turso.TursoConnection
	inner   driver.Conn
	execer  driver.ExecerContext
	queryer driver.QueryerContext
	prep    driver.ConnPrepareContext
	pinger  driver.Pinger

	closeOnce sync.Once
	closeErr  error
}

var (
	_ driver.Conn               = (*sharedConn)(nil)
	_ driver.ConnPrepareContext = (*sharedConn)(nil)
	_ driver.ExecerContext      = (*sharedConn)(nil)
	_ driver.QueryerContext     = (*sharedConn)(nil)
	_ driver.Pinger             = (*sharedConn)(nil)
	_ driver.ConnBeginTx        = (*sharedConn)(nil)
	_ driver.SessionResetter    = (*sharedConn)(nil)
)

func (c *sharedConn) Prepare(query string) (driver.Stmt, error) {
	return c.inner.Prepare(query)
}

func (c *sharedConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	return c.prep.PrepareContext(ctx, query)
}

func (c *sharedConn) Close() error {
	c.closeOnce.Do(func() {
		c.closeErr = c.inner.Close()
		c.shared.releaseConn()
	})
	return c.closeErr
}

func (c *sharedConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *sharedConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	beginSQL := "BEGIN"
	if !opts.ReadOnly {
		switch TxModeFromContext(ctx) {
		case TxModeConcurrent:
			beginSQL = "BEGIN CONCURRENT"
		case TxModeImmediate:
			beginSQL = "BEGIN IMMEDIATE"
		}
	}
	if _, err := c.execer.ExecContext(ctx, beginSQL, nil); err != nil {
		return nil, err
	}
	return &sharedTx{conn: c}, nil
}

func (c *sharedConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	return c.execer.ExecContext(ctx, query, args)
}

func (c *sharedConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	return c.queryer.QueryContext(ctx, query, args)
}

func (c *sharedConn) Ping(ctx context.Context) error {
	rows, err := c.queryer.QueryContext(ctx, "SELECT 1", nil)
	if err != nil {
		return err
	}
	return rows.Close()
}

func (c *sharedConn) ResetSession(ctx context.Context) error {
	if !c_turso_connection_get_autocommit(c.rawConn) {
		_, _ = c.execer.ExecContext(ctx, "ROLLBACK", nil)
		if !c_turso_connection_get_autocommit(c.rawConn) {
			return driver.ErrBadConn
		}
	}
	return nil
}

type sharedTx struct {
	conn *sharedConn
	done bool
}

var _ driver.Tx = (*sharedTx)(nil)

func (tx *sharedTx) Commit() error {
	if tx.done {
		return turso.ErrTursoTxDone
	}
	tx.done = true
	_, err := tx.conn.execer.ExecContext(context.Background(), "COMMIT", nil)
	if err != nil {
		// BusySnapshot and some commit failures leave the transaction open on
		// the connection; ensure it rolls back before returning to the pool.
		if !c_turso_connection_get_autocommit(tx.conn.rawConn) {
			_, _ = tx.conn.execer.ExecContext(context.Background(), "ROLLBACK", nil)
		}
		return err
	}
	return nil
}

func (tx *sharedTx) Rollback() error {
	if tx.done {
		return turso.ErrTursoTxDone
	}
	tx.done = true
	// WriteWriteConflict and SchemaConflict auto-roll back inside Turso.
	if c_turso_connection_get_autocommit(tx.conn.rawConn) {
		return nil
	}
	_, err := tx.conn.execer.ExecContext(context.Background(), "ROLLBACK", nil)
	if err != nil && c_turso_connection_get_autocommit(tx.conn.rawConn) {
		return nil
	}
	return err
}
