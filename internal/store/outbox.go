package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgconn"
	"go.mau.fi/util/dbutil"
)

// Event is one incoming event on its way to the control server.
type Event struct {
	// ID is set by Next; Append ignores it.
	ID        int64
	AccountID string
	Kind      string
	// DedupKey names the event within its account: the same event, received
	// again, has the same key. One that cannot be stored as it is, or is longer
	// than 512 bytes, is stored as its hash, which is what Next answers.
	DedupKey string
	TS       time.Time
	Source   string
	// Data is stored as JSON. Next answers its numbers as json.Number, so that
	// 64-bit integers keep every digit. U+0000 is stored as U+FFFD.
	Data map[string]any
}

var (
	// ErrNoDedupKey: every event needs a dedup key.
	ErrNoDedupKey = errors.New("the event has no dedup key")
	// ErrNotEncodable: Data has a value without a JSON form. See Encodable.
	ErrNotEncodable = errors.New("the event's data cannot be encoded")
	// ErrRefused: Postgres can never store this event's data, whatever its state.
	ErrRefused = errors.New("the event's data cannot be stored")
)

const (
	// maxKeyBytes keeps a key well within what an index entry can hold.
	maxKeyBytes = 512
	// maxPayloadBytes is far more than any event has, and far less than the size
	// at which Postgres and its driver fail in ways not told from an outage.
	maxPayloadBytes = 16 << 20
	maxErrorBytes   = 500
	// deliveredKept is how long a delivered row's dedup key is remembered.
	deliveredKept = "24 hours"
)

// payload is what a row stores of an Event. The rest is in its columns. TS is in
// Unix milliseconds: time.Time has no JSON for a year past 9999, and the time
// comes from the sender's phone.
type payload struct {
	Kind   string         `json:"kind"`
	TS     int64          `json:"ts"`
	Source string         `json:"source"`
	Data   map[string]any `json:"data"`
}

// Append stores an event and returns its row's id. If the account has a row
// with the same key, waiting, parked or delivered, that row's id is returned
// and nothing changes.
//
// Appends for one account wait for each other until their transactions end, so
// that its ids are committed in order: Next never meets an id lower than one it
// has already passed. A transaction that appends for more than one account can
// therefore deadlock with another that does.
//
// ErrNotEncodable and ErrRefused are about this event: trying it again is no
// use. Every other error is about the moment.
func (d *DB) Append(ctx context.Context, e Event) (int64, error) {
	if e.DedupKey == "" {
		return 0, ErrNoDedupKey
	}
	stored, err := encodePayload(payload{Kind: e.Kind, TS: e.TS.UnixMilli(), Source: e.Source, Data: e.Data})
	if err != nil {
		return 0, err
	}
	var id int64
	err = d.Txn(ctx, func(ctx context.Context) error {
		if _, err := d.db.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, appendLockKey(e.AccountID)); err != nil {
			return err
		}
		// The update changes nothing. It is there to return the existing row's id:
		// DO NOTHING returns none, and a second statement could find it pruned.
		return d.db.QueryRow(ctx, `
			INSERT INTO outbox (account_id, dedup_key, payload) VALUES ($1, $2, $3)
			ON CONFLICT (account_id, dedup_key) DO UPDATE SET dedup_key = excluded.dedup_key
			RETURNING id`, e.AccountID, storedKey(e.DedupKey), stored).Scan(&id)
	})
	if refusesTheRow(err) {
		return 0, fmt.Errorf("%w: %w", ErrRefused, err)
	} else if err != nil {
		return 0, fmt.Errorf("store the event: %w", err)
	}
	return id, nil
}

// appendLockKey is the key of the account's advisory lock in Append. The prefix
// keeps it apart from the keys of LockACI, which hashes 16 bare bytes.
func appendLockKey(accountID string) int64 {
	return lockKey("outbox append:" + accountID)
}

// refusesTheRow says whether Postgres failed because of the values it was given:
// SQLSTATE class 22 (data exception), or 54001, nested too deep. 54000 is
// ambiguous, a value over some limit or a database that has run out of
// transaction ids and refuses every write, so it counts as an outage. The rest of
// class 54 is about the statement.
func refusesTheRow(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) &&
		(strings.HasPrefix(pgErr.Code, "22") || pgErr.Code == "54001")
}

// storedKey returns the key as it is stored. One that Postgres or the index
// cannot take is hashed: replacing characters could make two keys one.
func storedKey(key string) string {
	if len(key) <= maxKeyBytes && utf8.ValidString(key) && !strings.Contains(key, "\x00") {
		return key
	}
	return fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(key)))
}

func encodePayload(p payload) (string, error) {
	b, err := json.Marshal(p)
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrNotEncodable, err)
	}
	// Marshal writes any depth of nesting, but what is nested too deep cannot be
	// read back.
	if !json.Valid(b) {
		return "", fmt.Errorf("%w: nested too deep", ErrNotEncodable)
	}
	if len(b) > maxPayloadBytes {
		return "", fmt.Errorf("%w: %d bytes", ErrRefused, len(b))
	}
	// jsonb refuses the escape of U+0000. Escaped backslashes are matched first,
	// so that a backslash followed by the text "u0000" is left alone.
	return strings.NewReplacer(`\\`, `\\`, `\u0000`, `\ufffd`).Replace(string(b)), nil
}

// maxSearchDepth is how many levels down Encodable looks for the very value that
// has no JSON form. Below that a whole branch is given up.
const maxSearchDepth = 8

// Encodable returns a copy of data in which every value that has no JSON form is
// nil. It looks into map[string]any and []any; any other type is one value.
func Encodable(data map[string]any) map[string]any {
	out := make(map[string]any, len(data))
	for k, v := range data {
		out[k] = encodable(v, maxSearchDepth)
	}
	return out
}

func encodable(v any, depth int) any {
	if b, err := json.Marshal(v); err == nil && json.Valid(b) {
		return v
	}
	if depth == 0 {
		return nil
	}
	switch v := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(v))
		for k, inner := range v {
			out[k] = encodable(inner, depth-1)
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, inner := range v {
			out[i] = encodable(inner, depth-1)
		}
		return out
	default:
		return nil
	}
}

// Next returns the account's oldest event that is neither parked nor delivered,
// and how long until it is due (0 when it is). A later event is never returned
// while an earlier one waits for its retry. With nothing waiting, the event is
// nil.
func (d *DB) Next(ctx context.Context, accountID string) (*Event, time.Duration, error) {
	e := Event{AccountID: accountID}
	var stored []byte
	var seconds float64
	err := d.db.QueryRow(ctx, `
		SELECT id, dedup_key, payload, greatest(extract(epoch FROM next_at - now()), 0)::float8
		  FROM outbox
		 WHERE account_id = $1 AND delivered_at IS NULL AND parked_at IS NULL
		 ORDER BY id LIMIT 1`, accountID).Scan(&e.ID, &e.DedupKey, &stored, &seconds)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, 0, nil
	} else if err != nil {
		return nil, 0, fmt.Errorf("read the next event: %w", err)
	}
	var p payload
	dec := json.NewDecoder(bytes.NewReader(stored))
	dec.UseNumber()
	if err := dec.Decode(&p); err != nil {
		return nil, 0, fmt.Errorf("decode event %d: %w", e.ID, err)
	}
	e.Kind, e.TS, e.Source, e.Data = p.Kind, time.UnixMilli(p.TS).UTC(), p.Source, p.Data
	return &e, time.Duration(seconds * float64(time.Second)), nil
}

// Done records that the event was delivered. Its payload is dropped; the row
// stays for its dedup key (see PruneDelivered).
func (d *DB) Done(ctx context.Context, id int64) error {
	if _, err := d.db.Exec(ctx, `
		UPDATE outbox
		   SET delivered_at = now(), payload = NULL, last_error = NULL,
		       parked_at = NULL, park_reason = NULL
		 WHERE id = $1 AND delivered_at IS NULL`, id); err != nil {
		return fmt.Errorf("mark event %d delivered: %w", id, err)
	}
	return nil
}

// Retry records a failed delivery of a waiting event and puts off the next one:
// by 1, 2, 4, 8, 16, 32 and from then on 60 seconds.
func (d *DB) Retry(ctx context.Context, id int64, errText string) error {
	// The exponent is bounded before power, which overflows on a large one.
	if _, err := d.db.Exec(ctx, `
		UPDATE outbox
		   SET attempts = attempts + 1, last_error = $2,
		       next_at = now() + make_interval(secs => least(power(2, least(attempts, 6)), 60))
		 WHERE id = $1 AND delivered_at IS NULL AND parked_at IS NULL`, id, cutError(errText)); err != nil {
		return fmt.Errorf("put off event %d: %w", id, err)
	}
	return nil
}

// Park sets a waiting event aside for good, so that the ones after it can go.
func (d *DB) Park(ctx context.Context, id int64, errText string) error {
	if _, err := d.db.Exec(ctx, `
		UPDATE outbox SET parked_at = now(), last_error = $2
		 WHERE id = $1 AND delivered_at IS NULL AND parked_at IS NULL`, id, cutError(errText)); err != nil {
		return fmt.Errorf("park event %d: %w", id, err)
	}
	return nil
}

// cutError makes any error text storable: valid UTF-8 without NUL, at most
// maxErrorBytes long.
func cutError(text string) string {
	text = strings.ReplaceAll(strings.ToValidUTF8(text, "\ufffd"), "\x00", "\ufffd")
	if len(text) <= maxErrorBytes {
		return text
	}
	end := maxErrorBytes
	for !utf8.RuneStart(text[end]) {
		end--
	}
	return text[:end]
}

// ParkAll parks every waiting event of the account for the given reason, and
// says how many those were.
func (d *DB) ParkAll(ctx context.Context, accountID, reason string) (int64, error) {
	return d.affected(ctx, "park the account's events", `
		UPDATE outbox SET parked_at = now(), park_reason = $2
		 WHERE account_id = $1 AND delivered_at IS NULL AND parked_at IS NULL`, accountID, reason)
}

// PruneParked removes the events ParkAll parked for reason longer than
// olderThan ago.
func (d *DB) PruneParked(ctx context.Context, reason string, olderThan time.Duration) (int64, error) {
	return d.affected(ctx, "prune parked events", `
		DELETE FROM outbox
		 WHERE parked_at < now() - make_interval(secs => $2) AND park_reason = $1`,
		reason, olderThan.Seconds())
}

// PruneRefused removes the events that Park has set aside longer than olderThan ago.
func (d *DB) PruneRefused(ctx context.Context, olderThan time.Duration) (int64, error) {
	return d.affected(ctx, "prune refused events", `
		DELETE FROM outbox WHERE parked_at < now() - make_interval(secs => $1) AND park_reason IS NULL`, olderThan.Seconds())
}

// Abandon is for an account that is gone: its waiting events are parked for the given reason,
// and what else its messages have left, the events that were refused and the chats, is removed.
func (d *DB) Abandon(ctx context.Context, accountID, reason string) error {
	return d.Txn(ctx, func(ctx context.Context) error {
		if _, err := d.affected(ctx, "remove the refused events", `
			DELETE FROM outbox WHERE account_id = $1 AND parked_at IS NOT NULL AND park_reason IS NULL`, accountID); err != nil {
			return err
		}
		if _, err := d.ParkAll(ctx, accountID, reason); err != nil {
			return err
		}
		_, err := d.affected(ctx, "remove the chats", `DELETE FROM chats WHERE account_id = $1`, accountID)
		return err
	})
}

// Leftovers returns the ids of accounts without a binding of which there is something that
// Abandon removes.
func (d *DB) Leftovers(ctx context.Context) ([]string, error) {
	list, err := dbutil.ConvertRowFn[string](dbutil.ScanSingleColumn[string]).NewRowIter(d.db.Query(ctx, `
		SELECT account_id FROM (
			SELECT account_id FROM chats UNION
			SELECT account_id FROM outbox WHERE parked_at IS NOT NULL AND park_reason IS NULL) left_over
		 WHERE NOT EXISTS (SELECT 1 FROM bindings b WHERE b.account_id = left_over.account_id) ORDER BY account_id`)).AsList()
	if err != nil {
		return nil, fmt.Errorf("look for what accounts have left: %w", err)
	}
	return list, nil
}

// PruneDelivered removes the rows of events delivered more than 24 hours ago.
func (d *DB) PruneDelivered(ctx context.Context) (int64, error) {
	return d.affected(ctx, "prune delivered events",
		`DELETE FROM outbox WHERE delivered_at < now() - $1::interval`, deliveredKept)
}

// affected runs a statement and says how many rows it changed.
func (d *DB) affected(ctx context.Context, what, query string, args ...any) (int64, error) {
	res, err := d.db.Exec(ctx, query, args...)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", what, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("%s: %w", what, err)
	}
	return n, nil
}

// Counts says how many events of the account wait and how many are parked, and
// when the oldest waiting one was stored (nil when none waits).
func (d *DB) Counts(ctx context.Context, accountID string) (pending, parked int64, oldest *time.Time, err error) {
	err = d.db.QueryRow(ctx, `
		SELECT count(*), min(created_at),
		       (SELECT count(*) FROM outbox WHERE account_id = $1 AND parked_at IS NOT NULL)
		  FROM outbox
		 WHERE account_id = $1 AND delivered_at IS NULL AND parked_at IS NULL`,
		accountID).Scan(&pending, &oldest, &parked)
	if err != nil {
		return 0, 0, nil, fmt.Errorf("count the account's events: %w", err)
	}
	return pending, parked, oldest, nil
}

// LastEventAt says when the account's newest event was stored, delivered or not.
// It is nil when none is left (see PruneDelivered).
func (d *DB) LastEventAt(ctx context.Context, accountID string) (*time.Time, error) {
	var last *time.Time
	err := d.db.QueryRow(ctx, `SELECT max(created_at) FROM outbox WHERE account_id = $1`, accountID).Scan(&last)
	if err != nil {
		return nil, fmt.Errorf("look for the account's last event: %w", err)
	}
	return last, nil
}

// Accounts returns, in order, the ids of the accounts that have a waiting event.
func (d *DB) Accounts(ctx context.Context) ([]string, error) {
	rows, err := d.db.Query(ctx, `
		SELECT DISTINCT account_id FROM outbox
		 WHERE delivered_at IS NULL AND parked_at IS NULL ORDER BY account_id`)
	if err != nil {
		return nil, fmt.Errorf("list the accounts with events: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("list the accounts with events: %w", err)
		}
		out = append(out, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list the accounts with events: %w", err)
	}
	return out, nil
}
