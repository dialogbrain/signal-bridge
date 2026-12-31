package store

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgconn"
)

func mustAppend(t *testing.T, d *DB, account, key string) int64 {
	t.Helper()
	id, err := d.Append(context.Background(), Event{AccountID: account, DedupKey: key, Kind: "message"})
	if err != nil {
		t.Fatalf("Append %s %s: %v", account, key, err)
	}
	return id
}

// mustNext returns the event Next answers, which may be nil.
func mustNext(t *testing.T, d *DB, account string) (*Event, time.Duration) {
	t.Helper()
	e, dueIn, err := d.Next(context.Background(), account)
	if err != nil {
		t.Fatalf("Next %s: %v", account, err)
	}
	return e, dueIn
}

// nextID is the id of the event Next answers, 0 for none.
func nextID(t *testing.T, d *DB, account string) int64 {
	t.Helper()
	if e, _ := mustNext(t, d, account); e != nil {
		return e.ID
	}
	return 0
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func mustCounts(t *testing.T, d *DB, account string) (pending, parked int64, oldest *time.Time) {
	t.Helper()
	pending, parked, oldest, err := d.Counts(context.Background(), account)
	must(t, err)
	return pending, parked, oldest
}

func TestAppendTwiceIsOneRow(t *testing.T) {
	d := TestDB(t)
	id := mustAppend(t, d, "a", "k")
	if again := mustAppend(t, d, "a", "k"); again != id {
		t.Errorf("second Append = %d, want %d", again, id)
	}
	if other := mustAppend(t, d, "b", "k"); other == id {
		t.Error("another account's event with the same key got the same row")
	}
	if pending, _, _ := mustCounts(t, d, "a"); pending != 1 {
		t.Errorf("pending = %d, want 1", pending)
	}
}

func TestAppendChangesNothingOfAnExistingRow(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	id, err := d.Append(ctx, Event{AccountID: "a", DedupKey: "k", Kind: "message"})
	must(t, err)
	must(t, d.Retry(ctx, id, "down"))
	row := func() []string {
		return queryStrings(t, d,
			`SELECT concat_ws(' ', id, payload, attempts, next_at, last_error,
			parked_at, delivered_at, created_at) FROM outbox`)
	}
	for _, state := range []string{"waiting", "parked", "delivered"} {
		switch state {
		case "parked":
			must(t, d.Park(ctx, id, "refused"))
		case "delivered":
			must(t, d.Done(ctx, id))
		}
		before := row()
		again, err := d.Append(ctx, Event{AccountID: "a", DedupKey: "k", Kind: "edit"})
		must(t, err)
		if again != id {
			t.Errorf("%s: Append = %d, want %d", state, again, id)
		}
		if after := row(); !slices.Equal(after, before) {
			t.Errorf("%s: row = %v, was %v", state, after, before)
		}
	}
}

func TestAppendNeedsADedupKey(t *testing.T) {
	d := TestDB(t)
	_, err := d.Append(context.Background(), Event{AccountID: "a", Kind: "message"})
	if !errors.Is(err, ErrNoDedupKey) {
		t.Errorf("Append = %v, want ErrNoDedupKey", err)
	}
	if e, _ := mustNext(t, d, "a"); e != nil {
		t.Errorf("a row was stored: %+v", e)
	}
}

// Every key can be stored, and two different keys never become one.
func TestAppendTakesAnyKey(t *testing.T) {
	d := TestDB(t)
	random := make([]byte, 6000)
	_, _ = rand.Read(random)
	long := base64.StdEncoding.EncodeToString(random)
	seen := map[int64]string{}
	for name, key := range map[string]string{
		"NUL":              "a\x00b",
		"another NUL":      "a\x00\x00b",
		"not UTF-8":        "a\xffb",
		"also not UTF-8":   "a\xfeb",
		"the replacement":  "a\ufffdb",
		"long":             long,
		"long, other end":  long + "x",
		"513 bytes":        strings.Repeat("k", 513),
		"512 bytes":        strings.Repeat("k", 512),
		"512 bytes in all": strings.Repeat("é", 256),
	} {
		id, err := d.Append(context.Background(), Event{AccountID: "a", DedupKey: key})
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if other, taken := seen[id]; taken {
			t.Errorf("%s and %s became one event", name, other)
		}
		seen[id] = name
		if again := mustAppend(t, d, "a", key); again != id {
			t.Errorf("%s: the repeat got row %d, want %d", name, again, id)
		}
	}
	kept := queryStrings(t, d, `SELECT count(*)::text FROM outbox WHERE dedup_key NOT LIKE 'sha256:%'`)
	if !slices.Equal(kept, []string{"3"}) {
		t.Errorf("%v keys were stored as they are, want 3", kept)
	}
}

// What fails for ever because of the event is told from what fails now.
func TestAppendNamesPermanentFailures(t *testing.T) {
	d := TestDB(t)
	deep := any("bottom")
	for range 10_500 {
		deep = []any{deep}
	}
	stackBreaker := any("bottom")
	for range 9_900 {
		stackBreaker = []any{stackBreaker}
	}
	mustExec(t, context.Background(), d, `ALTER DATABASE `+queryStrings(t, d, `SELECT current_database()`)[0]+
		` SET max_stack_depth = '100kB'`)
	d.db.RawDB.SetMaxIdleConns(0) // so that the setting is in force
	for name, c := range map[string]struct {
		value any
		want  error
	}{
		"NaN":                     {math.NaN(), ErrNotEncodable},
		"channel":                 {make(chan int), ErrNotEncodable},
		"too deep to read back":   {deep, ErrNotEncodable},
		"too deep for Postgres":   {stackBreaker, ErrRefused},
		"number out of range":     {json.Number("1e999999"), ErrRefused},
		"half a surrogate pair":   {json.RawMessage(`"\ud800"`), ErrRefused},
		"more than 16 MiB":        {strings.Repeat("x", 17<<20), ErrRefused},
		"a string of 15 MiB":      {strings.Repeat("x", 15<<20), nil},
		"text that is not UTF-8":  {"\xff\x00", nil},
		"a number of many digits": {json.Number("1e1000"), nil},
	} {
		_, err := d.Append(context.Background(), Event{AccountID: name, DedupKey: "k", Data: map[string]any{"v": c.value}})
		if !errors.Is(err, c.want) {
			t.Errorf("%s: Append = %v, want %v", name, err, c.want)
			continue
		}
		if e, _ := mustNext(t, d, name); (e != nil) != (c.want == nil) {
			t.Errorf("%s: Next = %v", name, e != nil)
		}
	}

	passing := func(name string, err error) {
		t.Helper()
		if err == nil || errors.Is(err, ErrNotEncodable) || errors.Is(err, ErrRefused) {
			t.Errorf("%s: Append = %v, want a passing failure", name, err)
		}
	}
	event := Event{AccountID: "a", DedupKey: "k"}
	passing("read-only", d.Txn(context.Background(), func(ctx context.Context) error {
		mustExec(t, ctx, d, `SET TRANSACTION READ ONLY`)
		_, err := d.Append(ctx, event)
		return err
	}))
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := d.Append(ended, event)
	passing("ended context", err)
}

func TestRefusesTheRow(t *testing.T) {
	for code, want := range map[string]bool{
		"22003": true, "22021": true, "22P02": true, "22P05": true, "54001": true,
		"54000": false, "54011": false, "54023": false,
		"08006": false, "25006": false, "40P01": false, "53100": false, "53200": false,
		"55P03": false, "57014": false, "57P01": false, "58030": false, "42P01": false,
	} {
		if got := refusesTheRow(fmt.Errorf("wrapped: %w", &pgconn.PgError{Code: code})); got != want {
			t.Errorf("%s: %v, want %v", code, got, want)
		}
	}
	if refusesTheRow(nil) || refusesTheRow(errors.New("no connection")) {
		t.Error("an error that is not from Postgres refuses the row")
	}
}

func TestEncodable(t *testing.T) {
	cycle := map[string]any{"x": 1}
	cycle["a"], cycle["b"] = cycle, cycle
	in := map[string]any{
		"text": "kept", "n": math.Inf(1), "typed": []float64{1, math.NaN()}, "cycle": cycle,
		"nested": map[string]any{"list": []any{1, func() {}, "kept"}},
	}
	got := Encodable(in)
	delete(got, "cycle")
	want := map[string]any{
		"text": "kept", "n": nil, "typed": nil,
		"nested": map[string]any{"list": []any{1, nil, "kept"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Encodable = %v, want %v", got, want)
	}
	if _, err := json.Marshal(Encodable(in)); err != nil {
		t.Errorf("the copy still cannot be encoded: %v", err)
	}
	if in["n"] != math.Inf(1) {
		t.Error("the original was changed")
	}
}

func TestAppendConcurrently(t *testing.T) {
	d := TestDB(t)
	ids := make([]int64, 20)
	var wg sync.WaitGroup
	for i := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id, err := d.Append(context.Background(), Event{AccountID: "a", DedupKey: "k"})
			if err != nil {
				t.Errorf("Append: %v", err)
			}
			ids[i] = id
		}()
	}
	wg.Wait()
	for _, id := range ids {
		if id != ids[0] || id == 0 {
			t.Fatalf("ids = %v, want all the same", ids)
		}
	}
	if pending, _, _ := mustCounts(t, d, "a"); pending != 1 {
		t.Errorf("pending = %d, want 1", pending)
	}
}

// An Append that meets the same key in a transaction not yet ended waits for it
// and answers with whatever that transaction left.
func TestAppendWaitsForTheSameKey(t *testing.T) {
	for name, commit := range map[string]bool{"committed": true, "rolled back": false} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			d := TestDB(t)
			written, end := make(chan int64), make(chan struct{})
			first := make(chan error, 1)
			undo := errors.New("roll back")
			go func() {
				first <- d.Txn(ctx, func(ctx context.Context) error {
					id, err := d.Append(ctx, Event{AccountID: "a", DedupKey: "k"})
					written <- id
					<-end
					if err == nil && !commit {
						err = undo
					}
					return err
				})
			}()
			firstID := <-written
			second := make(chan int64, 1)
			go func() {
				id, err := d.Append(ctx, Event{AccountID: "a", DedupKey: "k"})
				if err != nil {
					t.Errorf("Append: %v", err)
				}
				second <- id
			}()
			TestWaitForLockWaiter(t, d, "advisory")
			close(end)

			if err := <-first; err != nil && !errors.Is(err, undo) {
				t.Fatalf("first: %v", err)
			}
			id := <-second
			if same := id == firstID; same != commit {
				t.Errorf("second Append = %d, first = %d", id, firstID)
			}
			if got := nextID(t, d, "a"); got != id {
				t.Errorf("Next = %d, want %d", got, id)
			}
		})
	}
}

// Ids of one account must become visible in order: were a later id committed
// first, it would be delivered before the earlier one. Accounts do not wait for
// each other.
func TestAppendIsInCommitOrderPerAccount(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	d := TestDB(t)
	written, end := make(chan int64, 1), make(chan struct{})
	first := make(chan error, 1)
	go func() {
		first <- d.Txn(ctx, func(ctx context.Context) error {
			id, err := d.Append(ctx, Event{AccountID: "a", DedupKey: "k1"})
			written <- id
			<-end
			return err
		})
	}()
	firstID := <-written
	second := make(chan int64, 1)
	go func() {
		id, err := d.Append(ctx, Event{AccountID: "a", DedupKey: "k2"})
		if err != nil {
			t.Errorf("Append: %v", err)
		}
		second <- id
	}()
	TestWaitForLockWaiter(t, d, "advisory")
	if _, err := d.Append(ctx, Event{AccountID: "b", DedupKey: "k3"}); err != nil {
		t.Errorf("another account's Append: %v", err)
	}
	select {
	case id := <-second:
		t.Errorf("Append = %d while an earlier one of the account is not committed", id)
	default:
	}

	close(end)
	must(t, <-first)
	if id := <-second; id <= firstID {
		t.Errorf("second id = %d, first = %d", id, firstID)
	}
}

// The time comes from the sender's phone, so it can be anything.
func TestAppendTakesAnyTime(t *testing.T) {
	d := TestDB(t)
	for name, ts := range map[string]time.Time{
		"zero":       {},
		"year 1":     time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC),
		"year 60000": time.Date(60000, 1, 1, 0, 0, 0, 0, time.UTC),
		"earliest":   time.UnixMilli(math.MinInt64),
		"latest":     time.UnixMilli(math.MaxInt64),
	} {
		_, err := d.Append(context.Background(), Event{AccountID: name, DedupKey: "k", TS: ts})
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if e, _ := mustNext(t, d, name); !e.TS.Equal(ts) {
			t.Errorf("%s: ts = %v, want %v", name, e.TS, ts)
		}
	}
	kinds := queryStrings(t, d, `SELECT DISTINCT jsonb_typeof(payload->'ts') FROM outbox`)
	if !slices.Equal(kinds, []string{"number"}) {
		t.Errorf("stored ts is a %v, want a number", kinds)
	}
}

func TestAppendJoinsATxn(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	undo := errors.New("roll back")
	err := d.Txn(ctx, func(ctx context.Context) error {
		if _, err := d.Append(ctx, Event{AccountID: "a", DedupKey: "k"}); err != nil {
			return err
		}
		return undo
	})
	if !errors.Is(err, undo) {
		t.Fatal(err)
	}
	if e, _ := mustNext(t, d, "a"); e != nil {
		t.Errorf("the rolled back event stayed: %+v", e)
	}
}

func TestEventComesBackAsItWas(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	ts := time.UnixMilli(1735689600123)
	id, err := d.Append(ctx, Event{
		AccountID: "a", Kind: "message", DedupKey: "k", TS: ts, Source: "history",
		Data: map[string]any{
			"ms":     int64(1735689600123),
			"big":    int64(1<<53 + 1),
			"max":    uint64(1<<64 - 1),
			"half":   0.5,
			"nested": map[string]any{"list": []any{int64(-(1<<62 + 1)), "x", true, nil}},
		},
	})
	must(t, err)

	got, dueIn := mustNext(t, d, "a")
	want := &Event{
		ID: id, AccountID: "a", Kind: "message", DedupKey: "k", TS: ts.UTC(), Source: "history",
		Data: map[string]any{
			"ms":     json.Number("1735689600123"),
			"big":    json.Number("9007199254740993"),
			"max":    json.Number("18446744073709551615"),
			"half":   json.Number("0.5"),
			"nested": map[string]any{"list": []any{json.Number("-4611686018427387905"), "x", true, nil}},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("event = %#v\nwant %#v", got, want)
	}
	if dueIn != 0 {
		t.Errorf("dueIn = %v, want 0", dueIn)
	}
	// The stored payload names no account: rows move between accounts.
	keys := queryStrings(t, d, `SELECT jsonb_object_keys(payload) FROM outbox ORDER BY 1`)
	if want := []string{"data", "kind", "source", "ts"}; !slices.Equal(keys, want) {
		t.Errorf("payload keys = %v, want %v", keys, want)
	}
}

// jsonb refuses U+0000. It is stored as U+FFFD; text that only looks like its
// escape stays.
func TestAppendReplacesNUL(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	_, err := d.Append(ctx, Event{AccountID: "a", DedupKey: "k", Data: map[string]any{
		"text":    "a\x00b\x00\x00",
		"k\x00":   []string{"\\\x00"},
		"literal": `\u0000 and \\u0000`,
	}})
	must(t, err)
	got, _ := mustNext(t, d, "a")
	want := map[string]any{
		"text":    "a\ufffdb\ufffd\ufffd",
		"k\ufffd": []any{"\\\ufffd"},
		"literal": `\u0000 and \\u0000`,
	}
	if !reflect.DeepEqual(got.Data, want) {
		t.Errorf("data = %q\nwant %q", got.Data, want)
	}
}

func TestNextKeepsOrder(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	first := mustAppend(t, d, "a", "k1")
	second := mustAppend(t, d, "a", "k2")
	mustAppend(t, d, "b", "k3")
	if got := nextID(t, d, "a"); got != first {
		t.Fatalf("Next = %d, want %d", got, first)
	}
	must(t, d.Retry(ctx, first, "down"))
	e, dueIn := mustNext(t, d, "a")
	if e == nil || e.ID != first {
		t.Fatalf("Next = %+v, want row %d, which waits for its retry", e, first)
	}
	if dueIn <= 0 || dueIn > time.Second {
		t.Errorf("dueIn = %v, want up to 1s", dueIn)
	}
	must(t, d.Done(ctx, first))
	if e, dueIn := mustNext(t, d, "a"); e == nil || e.ID != second || dueIn != 0 {
		t.Errorf("Next = %+v in %v, want row %d now", e, dueIn, second)
	}
	must(t, d.Done(ctx, second))
	if e, dueIn := mustNext(t, d, "a"); e != nil || dueIn != 0 {
		t.Errorf("Next = %+v in %v, want nothing", e, dueIn)
	}
}

func TestParkLetsTheNextOneGo(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	first := mustAppend(t, d, "a", "k1")
	second := mustAppend(t, d, "a", "k2")
	must(t, d.Park(ctx, first, "unprocessable"))
	if got := nextID(t, d, "a"); got != second {
		t.Errorf("Next = %d, want %d", got, second)
	}
	// A parked row is left alone.
	must(t, d.Retry(ctx, first, "late"))
	got := queryStrings(t, d,
		`SELECT concat_ws(' ', last_error, attempts) FROM outbox WHERE id = $1`, first)
	if want := []string{"unprocessable 0"}; !slices.Equal(got, want) {
		t.Errorf("parked row = %v, want %v", got, want)
	}
	if pending, parked, _ := mustCounts(t, d, "a"); pending != 1 || parked != 1 {
		t.Errorf("pending, parked = %d, %d, want 1, 1", pending, parked)
	}
}

// pauseAfterRetry retries the row and reads how long it now waits, in one
// transaction, so that both see the same now().
func pauseAfterRetry(t *testing.T, d *DB, id int64) float64 {
	t.Helper()
	var seconds float64
	must(t, d.Txn(context.Background(), func(ctx context.Context) error {
		if err := d.Retry(ctx, id, "down"); err != nil {
			return err
		}
		return d.db.QueryRow(ctx,
			`SELECT extract(epoch FROM next_at - now())::float8 FROM outbox WHERE id = $1`, id).Scan(&seconds)
	}))
	return seconds
}

func TestRetryNeverGivesUp(t *testing.T) {
	d := TestDB(t)
	id := mustAppend(t, d, "a", "k")
	var pauses []float64
	for range 500 {
		pauses = append(pauses, pauseAfterRetry(t, d, id))
	}
	if want := []float64{1, 2, 4, 8, 16, 32, 60, 60, 60}; !slices.Equal(pauses[:9], want) {
		t.Errorf("first pauses = %v, want %v", pauses[:9], want)
	}
	if longest := slices.Max(pauses); longest != 60 {
		t.Errorf("longest pause = %v s, want 60", longest)
	}
	mustExec(t, context.Background(), d, `UPDATE outbox SET attempts = 1000000`)
	if got := pauseAfterRetry(t, d, id); got != 60 {
		t.Errorf("pause after a million attempts = %v s, want 60", got)
	}
	e, dueIn := mustNext(t, d, "a")
	if e == nil || e.ID != id || dueIn <= 0 || dueIn > time.Minute {
		t.Errorf("Next = %+v in %v, want row %d within a minute", e, dueIn, id)
	}
}

func TestLastErrorIsCut(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	for name, c := range map[string]struct{ text, want string }{
		"short":       {"no route", "no route"},
		"long":        {strings.Repeat("x", 600), strings.Repeat("x", 500)},
		"mid rune":    {"x" + strings.Repeat("é", 300), "x" + strings.Repeat("é", 249)},
		"NUL":         {"a\x00b", "a\ufffdb"},
		"not UTF-8":   {"a\xffb", "a\ufffdb"},
		"cut and NUL": {strings.Repeat("\x00", 300), strings.Repeat("\ufffd", 166)},
	} {
		for verb, store := range map[string]func(context.Context, int64, string) error{
			"Retry": d.Retry, "Park": d.Park,
		} {
			id := mustAppend(t, d, "a", name+verb)
			if err := store(ctx, id, c.text); err != nil {
				t.Fatalf("%s %s: %v", verb, name, err)
			}
			got := queryStrings(t, d, `SELECT last_error FROM outbox WHERE id = $1`, id)[0]
			if got != c.want || !utf8.ValidString(got) {
				t.Errorf("%s %s: last_error = %q (%d bytes)", verb, name, got, len(got))
			}
		}
	}
}

func TestDoneIsRememberedForADay(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	id := mustAppend(t, d, "a", "k")
	must(t, d.Done(ctx, id))

	left := queryStrings(t, d,
		`SELECT concat_ws(' ', payload IS NULL, delivered_at IS NOT NULL) FROM outbox`)
	if want := []string{"t t"}; !slices.Equal(left, want) {
		t.Errorf("delivered row (payload gone, marked) = %v, want %v", left, want)
	}
	if again := mustAppend(t, d, "a", "k"); again != id {
		t.Errorf("Append after Done = %d, want %d", again, id)
	}
	if e, _ := mustNext(t, d, "a"); e != nil {
		t.Errorf("Next = %+v, want nothing", e)
	}
	if pending, parked, oldest := mustCounts(t, d, "a"); pending != 0 || parked != 0 || oldest != nil {
		t.Errorf("Counts = %d, %d, %v, want nothing", pending, parked, oldest)
	}

	prune := func(want int64) {
		t.Helper()
		n, err := d.PruneDelivered(ctx)
		must(t, err)
		if n != want {
			t.Errorf("PruneDelivered = %d, want %d", n, want)
		}
	}
	mustAppend(t, d, "a", "waiting")
	mustExec(t, ctx, d, `UPDATE outbox SET created_at = now() - interval '48 hours'`)
	prune(0)
	mustExec(t, ctx, d, `UPDATE outbox SET delivered_at = now() - interval '23 hours' WHERE id = $1`, id)
	prune(0)
	mustExec(t, ctx, d, `UPDATE outbox SET delivered_at = now() - interval '25 hours' WHERE id = $1`, id)
	prune(1)
	if again := mustAppend(t, d, "a", "k"); again == id {
		t.Error("the key is still remembered after its row was pruned")
	}
}

// A row parked while it was being sent, and then accepted, is delivered.
func TestDoneOfAParkedRow(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	id := mustAppend(t, d, "a", "k")
	_, err := d.ParkAll(ctx, "a", "account_gone")
	must(t, err)
	must(t, d.Done(ctx, id))
	must(t, d.Park(ctx, id, "late"))
	if pending, parked, _ := mustCounts(t, d, "a"); pending != 0 || parked != 0 {
		t.Errorf("pending, parked = %d, %d, want 0, 0", pending, parked)
	}
}

func TestCountsAndAccounts(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	accounts := func(want ...string) {
		t.Helper()
		got, err := d.Accounts(ctx)
		must(t, err)
		if !slices.Equal(got, want) {
			t.Errorf("Accounts = %v, want %v", got, want)
		}
	}
	accounts()
	delivered := mustAppend(t, d, "b", "k1")
	parked := mustAppend(t, d, "b", "k2")
	older := mustAppend(t, d, "b", "k3")
	mustAppend(t, d, "b", "k4")
	mustAppend(t, d, "a", "k5")
	gone := mustAppend(t, d, "parked only", "k6")
	mustExec(t, ctx, d, `UPDATE outbox SET created_at = now() - interval '3 hours' WHERE id IN ($1, $2)`,
		delivered, parked)
	mustExec(t, ctx, d, `UPDATE outbox SET created_at = now() - interval '1 hour' WHERE id = $1`, older)
	must(t, d.Done(ctx, delivered))
	must(t, d.Park(ctx, parked, "no"))
	must(t, d.Park(ctx, gone, "no"))

	accounts("a", "b")
	pending, parkedCount, oldest := mustCounts(t, d, "b")
	if pending != 2 || parkedCount != 1 {
		t.Errorf("pending, parked = %d, %d, want 2, 1", pending, parkedCount)
	}
	if oldest == nil {
		t.Fatal("no oldest")
	}
	if age := time.Since(*oldest); age < 59*time.Minute || age > 61*time.Minute {
		t.Errorf("oldest is %v old, want 1h: the oldest waiting event", age)
	}
}

func TestLastEventAt(t *testing.T) {
	d, ctx := TestDB(t), context.Background()
	if last, err := d.LastEventAt(ctx, "a"); err != nil || last != nil {
		t.Errorf("without events = %v, %v, want none", last, err)
	}
	id := mustAppend(t, d, "a", "1")
	mustAppend(t, d, "b", "1")
	must(t, d.Done(ctx, id))
	mustExec(t, ctx, d, `UPDATE outbox SET created_at = '2025-01-01T00:00:00Z' WHERE account_id = 'a'`)
	last, err := d.LastEventAt(ctx, "a")
	if err != nil || last == nil || !last.Equal(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)) {
		t.Errorf("last event = %v, %v", last, err)
	}
}

func TestPruneRefused(t *testing.T) {
	d, ctx := TestDB(t), context.Background()
	for _, key := range []string{"old", "new", "gone", "waits"} {
		id, err := d.Append(ctx, Event{AccountID: "a", DedupKey: key})
		must(t, err)
		if key != "gone" && key != "waits" {
			must(t, d.Park(ctx, id, "422"))
		}
		if key == "gone" {
			_, err := d.ParkAll(ctx, "a", "account_gone")
			must(t, err)
		}
	}
	TestExec(t, d, `UPDATE outbox SET parked_at = now() - interval '31 days' WHERE dedup_key IN ('old', 'gone')`)
	if n, err := d.PruneRefused(ctx, 30*24*time.Hour); err != nil || n != 1 {
		t.Errorf("%d removed, %v, want 1", n, err)
	}
	if n := TestCount(t, d, `SELECT count(*) FROM outbox WHERE dedup_key = 'old'`); n != 0 {
		t.Error("the old one is still there")
	}
}

func TestParkAllAndPruneParked(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	delivered := mustAppend(t, d, "a", "k1")
	refused := mustAppend(t, d, "a", "k2")
	mustAppend(t, d, "a", "k3")
	mustAppend(t, d, "a", "k4")
	other := mustAppend(t, d, "b", "k5")
	must(t, d.Done(ctx, delivered))
	must(t, d.Park(ctx, refused, "refused"))

	n, err := d.ParkAll(ctx, "a", "account_gone")
	must(t, err)
	if n != 2 {
		t.Errorf("ParkAll = %d, want the 2 waiting rows", n)
	}
	got := queryStrings(t, d, `
		SELECT concat_ws(' ', dedup_key, park_reason, last_error) FROM outbox
		 WHERE parked_at IS NOT NULL ORDER BY id`)
	if want := []string{"k2 refused", "k3 account_gone", "k4 account_gone"}; !slices.Equal(got, want) {
		t.Errorf("parked = %v, want %v", got, want)
	}
	if nextID(t, d, "a") != 0 || nextID(t, d, "b") != other {
		t.Error("ParkAll left a row of the account waiting, or took another's")
	}

	prune := func(olderThan time.Duration, want int64) {
		t.Helper()
		n, err := d.PruneParked(ctx, "account_gone", olderThan)
		must(t, err)
		if n != want {
			t.Errorf("PruneParked(%v) = %d, want %d", olderThan, n, want)
		}
	}
	mustExec(t, ctx, d, `UPDATE outbox SET parked_at = now() - interval '2 hours' WHERE parked_at IS NOT NULL`)
	prune(3*time.Hour, 0)
	prune(time.Hour, 2)
	if _, parked, _ := mustCounts(t, d, "a"); parked != 1 {
		t.Errorf("parked = %d, want the row parked for another reason", parked)
	}
}
