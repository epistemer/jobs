// Package spike is throwaway research for jobs' spikes S1–S4 (brief §11): a
// bolt store with the brief's shape (one primary bucket, one wake-time
// index, protobuf records written with protowire so there is no codegen, a
// store-owned clock, claim tokens, leases) and a small runner. Nothing here
// is the library.
package spike

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"sync"
	"time"

	bolt "go.etcd.io/bbolt"
	"google.golang.org/protobuf/encoding/protowire"
)

var (
	ErrRunning   = errors.New("jobs: the job is running")
	ErrLeaseLost = errors.New("jobs: lease lost")
	ErrNotFound  = errors.New("jobs: not found")
)

type Phase uint8

const (
	Queued Phase = iota + 1
	Running
	Done
	Failed
	Cancelled
)

// Clock is owned by the store: its methods take no "now".
type Clock interface{ Now() time.Time }

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

// Fake is the test clock.
type Fake struct {
	mu sync.Mutex
	t  time.Time
}

func NewFake(t time.Time) *Fake { return &Fake{t: t} }
func (f *Fake) Now() time.Time  { f.mu.Lock(); defer f.mu.Unlock(); return f.t }
func (f *Fake) Advance(d time.Duration) {
	f.mu.Lock()
	f.t = f.t.Add(d)
	f.mu.Unlock()
}

// Job is what Put takes. Every > 0 makes an anchored recurring job: runs at
// Anchor + k·Every.
type Job struct {
	Name, Key   string
	At          time.Time
	Every       time.Duration
	Payload     []byte
	MaxAttempts int
}

// Record is the stored state of a job.
type Record struct {
	Name, Key       string
	Phase           Phase
	ScheduledAt     int64 // unix nanos: when this run was due
	AvailableAt     int64 // a queued job's wake time
	LeaseEnd        int64 // a running job's wake time
	Attempts        int32
	MaxAttempts     int32
	Token, RunID    string
	EveryNanos      int64
	AnchorNanos     int64
	LastError       string
	Payload         []byte
	CancelRequested bool
	Finished        int64
}

// wake is the time the index files the record under.
func (r *Record) wake() int64 {
	if r.Phase == Running {
		return r.LeaseEnd
	}
	return r.AvailableAt
}

func (r *Record) indexed() bool { return r.Phase == Queued || r.Phase == Running }

// Encode and decode with protowire: field numbers are the protobuf schema a
// real jobs.proto would have.
func (r *Record) Encode() []byte {
	var b []byte
	s := func(n protowire.Number, v string) {
		if v != "" {
			b = protowire.AppendTag(b, n, protowire.BytesType)
			b = protowire.AppendString(b, v)
		}
	}
	i := func(n protowire.Number, v int64) {
		if v != 0 {
			b = protowire.AppendTag(b, n, protowire.VarintType)
			b = protowire.AppendVarint(b, uint64(v))
		}
	}
	s(1, r.Name)
	s(2, r.Key)
	i(3, int64(r.Phase))
	i(4, r.ScheduledAt)
	i(5, r.AvailableAt)
	i(6, r.LeaseEnd)
	i(7, int64(r.Attempts))
	i(8, int64(r.MaxAttempts))
	s(9, r.Token)
	s(10, r.RunID)
	i(11, r.EveryNanos)
	i(12, r.AnchorNanos)
	s(13, r.LastError)
	if len(r.Payload) > 0 {
		b = protowire.AppendTag(b, 14, protowire.BytesType)
		b = protowire.AppendBytes(b, r.Payload)
	}
	if r.CancelRequested {
		i(15, 1)
	}
	i(16, r.Finished)
	return b
}

func Decode(b []byte) (Record, error) {
	var r Record
	for len(b) > 0 {
		n, t, m := protowire.ConsumeTag(b)
		if m < 0 {
			return r, protowire.ParseError(m)
		}
		b = b[m:]
		switch t {
		case protowire.VarintType:
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return r, protowire.ParseError(m)
			}
			b = b[m:]
			switch n {
			case 3:
				r.Phase = Phase(v)
			case 4:
				r.ScheduledAt = int64(v)
			case 5:
				r.AvailableAt = int64(v)
			case 6:
				r.LeaseEnd = int64(v)
			case 7:
				r.Attempts = int32(v)
			case 8:
				r.MaxAttempts = int32(v)
			case 11:
				r.EveryNanos = int64(v)
			case 12:
				r.AnchorNanos = int64(v)
			case 15:
				r.CancelRequested = v != 0
			case 16:
				r.Finished = int64(v)
			}
		case protowire.BytesType:
			v, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return r, protowire.ParseError(m)
			}
			b = b[m:]
			switch n {
			case 1:
				r.Name = string(v)
			case 2:
				r.Key = string(v)
			case 9:
				r.Token = string(v)
			case 10:
				r.RunID = string(v)
			case 13:
				r.LastError = string(v)
			case 14:
				r.Payload = append([]byte(nil), v...)
			}
		default:
			m := protowire.ConsumeFieldValue(n, t, b)
			if m < 0 {
				return r, protowire.ParseError(m)
			}
			b = b[m:]
		}
	}
	return r, nil
}

var (
	jobsBucket = []byte("jobs")
	wakeBucket = []byte("wake")
)

// Store is the bolt store.
type Store struct {
	DB    *bolt.DB
	Clock Clock
}

func Open(path string, c Clock) (*Store, error) {
	db, err := bolt.Open(path, 0o600, &bolt.Options{Timeout: 5 * time.Second})
	if err != nil {
		return nil, err
	}
	if c == nil {
		c = realClock{}
	}
	if err := db.Update(func(tx *bolt.Tx) error {
		if _, err := tx.CreateBucketIfNotExists(jobsBucket); err != nil {
			return err
		}
		_, err := tx.CreateBucketIfNotExists(wakeBucket)
		return err
	}); err != nil {
		return nil, err
	}
	return &Store{DB: db, Clock: c}, nil
}

func (s *Store) Close() error { return s.DB.Close() }

func primaryKey(name, key string) []byte {
	b := make([]byte, 0, 2+len(name)+len(key))
	b = binary.BigEndian.AppendUint16(b, uint16(len(name)))
	b = append(b, name...)
	return append(b, key...)
}

func wakeKey(name string, wake int64, key string) []byte {
	b := make([]byte, 0, 2+len(name)+8+len(key))
	b = binary.BigEndian.AppendUint16(b, uint16(len(name)))
	b = append(b, name...)
	b = binary.BigEndian.AppendUint64(b, uint64(wake)^(1<<63)) // sign-flipped
	return append(b, key...)
}

func namePrefix(name string) []byte {
	b := binary.BigEndian.AppendUint16(nil, uint16(len(name)))
	return append(b, name...)
}

func newID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func put(tx *bolt.Tx, r *Record, old *Record) error {
	if old != nil && old.indexed() {
		if err := tx.Bucket(wakeBucket).Delete(wakeKey(old.Name, old.wake(), old.Key)); err != nil {
			return err
		}
	}
	if err := tx.Bucket(jobsBucket).Put(primaryKey(r.Name, r.Key), r.Encode()); err != nil {
		return err
	}
	if r.indexed() {
		return tx.Bucket(wakeBucket).Put(wakeKey(r.Name, r.wake(), r.Key), nil)
	}
	return nil
}

func get(tx *bolt.Tx, name, key string) (*Record, error) {
	v := tx.Bucket(jobsBucket).Get(primaryKey(name, key))
	if v == nil {
		return nil, ErrNotFound
	}
	r, err := Decode(v)
	return &r, err
}

// PutTx is Put inside the caller's transaction (the Enqueue(tx) of §5).
func (s *Store) PutTx(tx *bolt.Tx, j Job) error {
	old, err := get(tx, j.Name, j.Key)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	if old != nil && old.Phase == Running {
		return ErrRunning
	}
	max := int32(j.MaxAttempts)
	if max == 0 {
		max = 5
	}
	r := &Record{Name: j.Name, Key: j.Key, Phase: Queued, ScheduledAt: j.At.UnixNano(), AvailableAt: j.At.UnixNano(),
		MaxAttempts: max, RunID: newID(), Payload: j.Payload, EveryNanos: int64(j.Every), AnchorNanos: j.At.UnixNano()}
	return put(tx, r, old)
}

func (s *Store) Put(j Job) error {
	return s.DB.Update(func(tx *bolt.Tx) error { return s.PutTx(tx, j) })
}

func (s *Store) Get(name, key string) (Record, error) {
	var out Record
	err := s.DB.View(func(tx *bolt.Tx) error {
		r, err := get(tx, name, key)
		if r != nil {
			out = *r
		}
		return err
	})
	return out, err
}

// first is the earliest index entry of a name: its wake time and key.
func first(c *bolt.Cursor, name string) (wake int64, key string, ok bool) {
	p := namePrefix(name)
	k, _ := c.Seek(p)
	if k == nil || !bytes.HasPrefix(k, p) || len(k) < len(p)+8 {
		return 0, "", false
	}
	w := int64(binary.BigEndian.Uint64(k[len(p):len(p)+8]) ^ (1 << 63))
	return w, string(k[len(p)+8:]), true
}

// Claim takes the earliest due job of any of names: a queued one whose time
// has come, or a running one whose lease ended. One transaction sets Running,
// a lease, a fresh token and Attempts+1; a job already at its maximum is
// failed (or, for an Every job, that run is, and the next tick is queued).
func (s *Store) Claim(names []string, lease time.Duration) (Record, bool, error) {
	var out Record
	var ok bool
	// A read-only look first: an Update that changes nothing still commits
	// (a meta page write and an fsync), which S3 measured at 1000 times a Wait.
	if d, any := s.Wait(names); !any || d > 0 {
		return out, false, nil
	}
	err := s.DB.Update(func(tx *bolt.Tx) error {
		now := s.Clock.Now().UnixNano()
		for {
			var best string
			var bestKey string
			var bestWake int64
			found := false
			c := tx.Bucket(wakeBucket).Cursor()
			for _, n := range names {
				if w, k, f := first(c, n); f && (!found || w < bestWake) {
					best, bestKey, bestWake, found = n, k, w, true
				}
			}
			if !found || bestWake > now {
				return nil
			}
			r, err := get(tx, best, bestKey)
			if err != nil {
				return err
			}
			old := *r
			if r.Phase == Running && r.Attempts >= r.MaxAttempts {
				// A run that kills its process can't loop for ever.
				s.exhaust(tx, r, &old, now, "attempts exhausted")
				continue
			}
			r.Phase = Running
			r.Attempts++
			r.Token = newID()
			r.LeaseEnd = now + int64(lease)
			if err := put(tx, r, &old); err != nil {
				return err
			}
			out, ok = *r, true
			return nil
		}
	})
	return out, ok, err
}

// exhaust ends a run for good: Failed, or for Every the next tick.
func (s *Store) exhaust(tx *bolt.Tx, r, old *Record, now int64, msg string) {
	r.LastError = msg
	r.Token = ""
	if r.EveryNanos > 0 {
		next(r, now)
	} else {
		r.Phase = Failed
		r.Finished = now
	}
	_ = put(tx, r, old)
}

// next queues an Every job's following run: the first anchor + k·d after
// now, with no catch-up and a new run id.
func next(r *Record, now int64) {
	d := r.EveryNanos
	k := (now-r.AnchorNanos)/d + 1
	if now < r.AnchorNanos {
		k = 0
	}
	t := r.AnchorNanos + k*d
	r.Phase, r.ScheduledAt, r.AvailableAt, r.Attempts, r.RunID, r.Token = Queued, t, t, 0, newID(), ""
	r.LeaseEnd = 0
}

// Renew extends a lease; a stale token is ErrLeaseLost.
func (s *Store) Renew(token string, name, key string, lease time.Duration) error {
	return s.DB.Update(func(tx *bolt.Tx) error {
		r, err := get(tx, name, key)
		if err != nil || r.Phase != Running || r.Token != token {
			return ErrLeaseLost
		}
		old := *r
		r.LeaseEnd = s.Clock.Now().Add(lease).UnixNano()
		return put(tx, r, &old)
	})
}

// Outcome is what a finished run reports.
type Outcome struct {
	Err       error
	Permanent bool
	Shutdown  bool // the handler stopped because the runner's context ended
	Backoff   time.Duration
}

// Finish records a run's outcome; a stale token is ErrLeaseLost and changes
// nothing.
func (s *Store) Finish(token, name, key string, o Outcome) error {
	return s.DB.Update(func(tx *bolt.Tx) error {
		r, err := get(tx, name, key)
		if err != nil || r.Phase != Running || r.Token != token {
			return ErrLeaseLost
		}
		old := *r
		now := s.Clock.Now().UnixNano()
		switch {
		case o.Err == nil && r.CancelRequested:
			r.Phase, r.Finished = Cancelled, now
		case o.Err == nil:
			if r.EveryNanos > 0 {
				next(r, now)
			} else {
				r.Phase, r.Finished, r.Token = Done, now, ""
			}
		case o.Shutdown:
			// Back to queued, available now, the attempt not counted.
			r.Phase, r.AvailableAt, r.Token = Queued, now, ""
			r.Attempts--
		case o.Permanent || r.Attempts >= r.MaxAttempts:
			r.LastError = o.Err.Error()
			if r.EveryNanos > 0 {
				next(r, now)
			} else {
				r.Phase, r.Finished, r.Token = Failed, now, ""
			}
		default:
			r.LastError = o.Err.Error()
			r.Phase, r.AvailableAt, r.Token = Queued, now+int64(o.Backoff), ""
		}
		return put(tx, r, &old)
	})
}

// Wait is how long until the next job or lease takeover of names is available,
// on the store's clock; false if there is none. It reads the index only.
func (s *Store) Wait(names []string) (time.Duration, bool) {
	var d time.Duration
	var ok bool
	_ = s.DB.View(func(tx *bolt.Tx) error {
		now := s.Clock.Now().UnixNano()
		c := tx.Bucket(wakeBucket).Cursor()
		var best int64
		for _, n := range names {
			if w, _, f := first(c, n); f && (!ok || w < best) {
				best, ok = w, true
			}
		}
		if ok {
			d = time.Duration(best - now)
			if d < 0 {
				d = 0
			}
		}
		return nil
	})
	return d, ok
}
