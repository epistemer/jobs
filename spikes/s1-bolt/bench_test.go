package spike

import (
	"fmt"
	"path/filepath"
	"sort"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

// S3: the cost of Wait and Claim with 100,000 queued jobs of which this
// runner handles a few names, and the writes per second beside an app's own.
func TestS3Scale(t *testing.T) {
	if testing.Short() {
		t.Skip("S3 takes a minute")
	}
	path := filepath.Join(t.TempDir(), "jobs.db")
	s, err := Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	const N = 100_000
	now := time.Now()
	start := time.Now()
	for b := 0; b < N/1000; b++ { // 1000 per transaction
		if err := s.DB.Update(func(tx *bolt.Tx) error {
			for i := 0; i < 1000; i++ {
				n := b*1000 + i
				// 200 names; this runner handles "n0".."n2" (1.5% of the jobs)
				j := Job{Name: fmt.Sprintf("n%d", n%200), Key: fmt.Sprint(n), At: now.Add(time.Hour + time.Duration(n)*time.Millisecond)}
				if err := s.PutTx(tx, j); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	load := time.Since(start)
	st, _ := s.DB.Begin(false)
	size := st.Size()
	_ = st.Rollback()
	t.Logf("loaded %d jobs in %v in batches of 1000 (%.0f jobs/s), file %.1f MiB (%.0f bytes/job)", N, load.Round(time.Millisecond), N/load.Seconds(), float64(size)/(1<<20), float64(size)/N)

	mine := []string{"n0", "n1", "n2"}
	timeIt := func(label string, k int, f func()) {
		d := make([]time.Duration, k)
		for i := range d {
			t0 := time.Now()
			f()
			d[i] = time.Since(t0)
		}
		sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
		t.Logf("%-34s p50 %v  p99 %v", label, d[k/2], d[k*99/100])
	}
	timeIt("Wait (nothing due), 3 names", 2000, func() { s.Wait(mine) })
	timeIt("Claim (nothing due), 3 names", 2000, func() { _, _, _ = s.Claim(mine, time.Minute) })

	// Make some of mine due and measure claim+finish with fsync, one job a transaction each.
	for i := 0; i < 500; i++ {
		_ = s.Put(Job{Name: mine[i%3], Key: fmt.Sprintf("due%d", i), At: now.Add(-time.Second)})
	}
	var tokens []Record
	timeIt("Claim (due) incl. fsync", 500, func() {
		r, ok, err := s.Claim(mine, time.Minute)
		if err != nil || !ok {
			t.Fatal(err, ok)
		}
		tokens = append(tokens, r)
	})
	timeIt("Finish incl. fsync", len(tokens), func() {
		r := tokens[0]
		tokens = tokens[1:]
		if err := s.Finish(r.Token, r.Name, r.Key, Outcome{}); err != nil {
			t.Fatal(err)
		}
	})

	// Beside an app's own writes: the app writes a record per transaction in
	// the same file while the runner claims; both pay for each other's fsync.
	if err := s.DB.Update(func(tx *bolt.Tx) error { _, err := tx.CreateBucketIfNotExists([]byte("app")); return err }); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	appWrites := make(chan int)
	go func() {
		n := 0
		for {
			select {
			case <-stop:
				appWrites <- n
				return
			default:
			}
			_ = s.DB.Update(func(tx *bolt.Tx) error { return tx.Bucket([]byte("app")).Put([]byte(fmt.Sprint(n)), []byte("x")) })
			n++
		}
	}()
	for i := 0; i < 500; i++ {
		_ = s.Put(Job{Name: mine[i%3], Key: fmt.Sprintf("due2-%d", i), At: now.Add(-time.Second)})
	}
	var rs []Record
	cstart := time.Now()
	timeIt("Claim (due) beside an app writer", 500, func() {
		r, ok, err := s.Claim(mine, time.Minute)
		if err != nil || !ok {
			t.Fatal(err, ok)
		}
		rs = append(rs, r)
	})
	el := time.Since(cstart)
	close(stop)
	n := <-appWrites
	t.Logf("beside it the app wrote %d records in %v (%.0f/s) while the runner claimed %.0f/s", n, el.Round(time.Millisecond), float64(n)/el.Seconds(), 500/el.Seconds())
}
