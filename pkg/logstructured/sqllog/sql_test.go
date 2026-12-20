package sqllog

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/k3s-io/kine/pkg/server"
)

type emptyDriver struct{}
type emptyConn struct{}
type emptyRows struct{}

func (emptyDriver) Open(string) (driver.Conn, error) { return emptyConn{}, nil }
func (emptyConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("not implemented")
}
func (emptyConn) Close() error              { return nil }
func (emptyConn) Begin() (driver.Tx, error) { return nil, errors.New("not implemented") }
func (emptyConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return emptyRows{}, nil
}
func (emptyRows) Columns() []string         { return []string{"rev", "compact", "id"} }
func (emptyRows) Close() error              { return nil }
func (emptyRows) Next([]driver.Value) error { return io.EOF }

func init() {
	sql.Register("sqllog_test_empty", emptyDriver{})
}

type flakyStartDialect struct {
	server.Dialect
	db           *sql.DB
	failAfterCnt int32
	afterCalls   atomic.Int32
	insertCalls  atomic.Int32
}

func (f *flakyStartDialect) After(ctx context.Context, prefix string, rev, limit int64) (*sql.Rows, error) {
	call := f.afterCalls.Add(1)
	if call <= f.failAfterCnt {
		return nil, errors.New("lookup db on 10.89.0.1:53: no such host")
	}
	return f.db.QueryContext(ctx, "SELECT 1")
}

func (f *flakyStartDialect) Insert(ctx context.Context, key string, create, delete bool, createRevision, previousRevision int64, ttl int64, value, prevValue []byte) (int64, error) {
	f.insertCalls.Add(1)
	return 1, nil
}

func TestStartRetriesTransientErrors(t *testing.T) {
	origBackoff := compactStartRetryBackoff
	compactStartRetryBackoff = time.Millisecond
	t.Cleanup(func() { compactStartRetryBackoff = origBackoff })

	db, err := sql.Open("sqllog_test_empty", "")
	if err != nil {
		t.Fatalf("open test db: %v", err)
	}
	defer db.Close()

	d := &flakyStartDialect{db: db, failAfterCnt: 3}
	l := New(d, time.Second, 0, time.Second, 5, minCompactBatchSize, 500)

	if err := l.Start(context.Background()); err != nil {
		t.Fatalf("Start failed after transient errors: %v", err)
	}
	if got := d.afterCalls.Load(); got != 4 {
		t.Fatalf("expected 4 After attempts (3 transient failures + 1 success), got %d", got)
	}
	if got := d.insertCalls.Load(); got != 1 {
		t.Fatalf("expected compact_rev_key Insert once, got %d", got)
	}
}

func TestStartFailsFastOnInvalidCompactBatchSize(t *testing.T) {
	d := &flakyStartDialect{failAfterCnt: 10}
	l := New(d, time.Second, 0, time.Second, 5, minCompactBatchSize-1, 500)

	if err := l.Start(context.Background()); err == nil {
		t.Fatal("expected error for compactBatchSize below minimum")
	}
	if got := d.afterCalls.Load(); got != 0 {
		t.Fatalf("expected no DB calls on invalid config, got %d", got)
	}
}

func TestStartStopsWhenContextCanceled(t *testing.T) {
	origBackoff := compactStartRetryBackoff
	compactStartRetryBackoff = 50 * time.Millisecond
	t.Cleanup(func() { compactStartRetryBackoff = origBackoff })

	d := &flakyStartDialect{failAfterCnt: 100}
	l := New(d, time.Second, 0, time.Second, 5, minCompactBatchSize, 500)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	if err := l.Start(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
}
