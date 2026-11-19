package chaos

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgconn/ctxwatch"
)

// Workload runs writers and records every acknowledged write.
type Workload struct {
	nextID   atomic.Int64
	mu       sync.Mutex
	acks     []Ack
	maxAcks  int
	attempts atomic.Int64
	errors   atomic.Int64
	// commits that returned success with "canceling wait for synchronous
	// replication": committed locally, not replicated. Never counted as acked.
	syncCancelled atomic.Int64
	stop          chan struct{}
	wg            sync.WaitGroup
	titlePrefix   string
}

func NewWorkload(firstID int64, maxAcks int, titlePrefix string) *Workload {
	w := &Workload{stop: make(chan struct{}), maxAcks: maxAcks, titlePrefix: titlePrefix}
	w.nextID.Store(firstID)
	return w
}

// connect opens a connection whose timeouts close the socket instead of
// sending a cancel request. A cancel during a synchronous-commit wait makes
// Postgres return success with only a WARNING, which would turn an
// unreplicated commit into an "acknowledged" one. See docs/postmortems.
func connect(ctx context.Context, dsn string, flag *atomic.Bool) (*pgx.Conn, error) {
	cfg, err := pgx.ParseConfig(dsn + " connect_timeout=2")
	if err != nil {
		return nil, err
	}
	cfg.BuildContextWatcherHandler = func(c *pgconn.PgConn) ctxwatch.Handler {
		return &pgconn.DeadlineContextWatcherHandler{Conn: c.Conn()}
	}
	cfg.OnNotice = func(_ *pgconn.PgConn, n *pgconn.Notice) {
		if strings.Contains(n.Message, "synchronous replication") {
			flag.Store(true)
		}
	}
	return pgx.ConnectConfig(ctx, cfg)
}

// Writer inserts rows in a loop through dsn until Stop. pad is the row
// payload size in bytes; pause is the sleep between writes.
func (w *Workload) Writer(dsn, src string, pad int, pause time.Duration, probeNode string) {
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		payload := strings.Repeat("x", pad)
		var conn *pgx.Conn
		var flag atomic.Bool
		defer func() {
			if conn != nil {
				conn.Close(context.Background())
			}
		}()
		for {
			select {
			case <-w.stop:
				return
			default:
			}
			if conn == nil {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				c, err := connect(ctx, dsn, &flag)
				cancel()
				if err != nil {
					w.sleep(100 * time.Millisecond)
					continue
				}
				conn = c
			}
			id := w.nextID.Add(1)
			flag.Store(false)
			w.attempts.Add(1)
			send := time.Now()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			var node string
			err := conn.QueryRow(ctx, `INSERT INTO writes (id, src, pad) VALUES ($1, $2, $3) RETURNING current_setting('cluster_name')`,
				id, src, payload).Scan(&node)
			cancel()
			ackAt := time.Now()
			if err != nil {
				w.errors.Add(1)
				var pgErr *pgconn.PgError
				if !errors.As(err, &pgErr) || conn.IsClosed() {
					conn.Close(context.Background())
					conn = nil
				}
				w.sleep(20 * time.Millisecond)
				continue
			}
			if flag.Load() {
				w.syncCancelled.Add(1)
				continue
			}
			node = strings.TrimPrefix(node, w.titlePrefix)
			w.mu.Lock()
			if len(w.acks) < w.maxAcks {
				w.acks = append(w.acks, Ack{ID: id, Node: node, Probe: probeNode != "", Send: send, Ack: ackAt})
			}
			full := len(w.acks) >= w.maxAcks
			w.mu.Unlock()
			if full {
				return // bounded memory: stop writing rather than grow without limit
			}
			if pause > 0 {
				w.sleep(pause)
			}
		}
	}()
}

func (w *Workload) sleep(d time.Duration) {
	select {
	case <-w.stop:
	case <-time.After(d):
	}
}

func (w *Workload) Stop() []Ack {
	close(w.stop)
	w.wg.Wait()
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.acks
}

func (w *Workload) Full() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.acks) >= w.maxAcks
}
