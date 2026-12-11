package pgx_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/epistemer/jobs"
	"github.com/epistemer/jobs/pgx"
)

type loadSettings struct{ settings }

func (loadSettings) JobsConcurrency() int { return 8 }

// TestSharedTxLoad measures runs a second when every task writes a business
// row in the run's transaction (roadmap M4): the number goes into the status
// log; the test fails only if a run is lost or doubled.
func TestSharedTxLoad(t *testing.T) {
	if testing.Short() {
		t.Skip("load measurement")
	}
	pool := fresh(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `DROP TABLE IF EXISTS load_rows; CREATE TABLE load_rows (key text PRIMARY KEY, n int NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	s, err := pgx.New(pool)
	if err != nil {
		t.Fatal(err)
	}
	j, err := jobs.New(s, loadSettings{})
	if err != nil {
		t.Fatal(err)
	}
	const n = 2000
	var done atomic.Int64
	finished := make(chan struct{})
	j.Handle("load.row", func(ctx context.Context, r jobs.Run) error {
		tx, _ := pgx.Tx(ctx)
		if _, err := tx.Exec(ctx, `INSERT INTO load_rows (key, n) VALUES ($1, 1)
			ON CONFLICT (key) DO UPDATE SET n = load_rows.n + 1`, r.Key); err != nil {
			return err
		}
		if done.Add(1) == n {
			close(finished)
		}
		return nil
	})
	for i := range n {
		if _, err := s.Put(ctx, jobs.Job{Name: "load.row", Key: fmt.Sprint(i), Schedule: jobs.At(time.Now().Add(-time.Second))}); err != nil {
			t.Fatal(err)
		}
	}
	runCtx, stop := context.WithCancel(ctx)
	errc := make(chan error, 1)
	start := time.Now()
	go func() { errc <- j.Run(runCtx) }()
	select {
	case <-finished:
	case <-time.After(2 * time.Minute):
		t.Fatalf("only %d of %d runs after 2 minutes", done.Load(), n)
	}
	took := time.Since(start)
	stop()
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	var rows, total int
	if err := pool.QueryRow(ctx, `SELECT count(*), coalesce(sum(n), 0) FROM load_rows`).Scan(&rows, &total); err != nil {
		t.Fatal(err)
	}
	var notDone int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE phase <> 'done'`).Scan(&notDone); err != nil {
		t.Fatal(err)
	}
	if rows != n || total != n || notDone != 0 {
		t.Errorf("rows %d, writes %d, jobs not done %d; want %d, %d, 0", rows, total, notDone, n, n)
	}
	t.Logf("%d runs, concurrency 8, one business write each in the run's transaction: %v, %.0f runs/s",
		n, took.Round(time.Millisecond), float64(n)/took.Seconds())
}
