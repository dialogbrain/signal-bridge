package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// Chat is what a message sent to a chat has to carry.
type Chat struct {
	// Revision is the newest one of the group that is known, 0 for a private chat.
	Revision uint32
	// Timer is after how many seconds a message disappears, 0 for never.
	Timer uint32
	// TimerVersion counts the changes of the timer. Groups and old clients have none: 0.
	TimerVersion uint32
}

// Note records what a message has told of its chat. Messages come in any order,
// so the revision and the version of the timer never go down here, and a timer of a
// lower version is ignored. One without a version (0: a group, or an old client)
// therefore replaces only a timer that has none either.
//
// A transaction that also writes to the outbox must do that first: see Rebind.
func (d *DB) Note(ctx context.Context, accountID, chat string, revision, timer, timerVersion uint32) error {
	return d.note(ctx, `
		INSERT INTO chats AS c (account_id, chat, revision, expire_timer, expire_version) VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (account_id, chat) DO UPDATE
		   SET revision = greatest(c.revision, excluded.revision),
		       expire_timer = CASE WHEN excluded.expire_version >= c.expire_version
		                           THEN excluded.expire_timer ELSE c.expire_timer END,
		       expire_version = greatest(c.expire_version, excluded.expire_version)`,
		accountID, chat, revision, timer, timerVersion)
}

// NoteRevision is Note for what tells the revision only.
func (d *DB) NoteRevision(ctx context.Context, accountID, chat string, revision uint32) error {
	return d.note(ctx, `
		INSERT INTO chats AS c (account_id, chat, revision) VALUES ($1, $2, $3)
		ON CONFLICT (account_id, chat) DO UPDATE SET revision = greatest(c.revision, excluded.revision)`,
		accountID, chat, revision)
}

// LowerRevision is for a noted revision that the group turned out not to have. One that
// was noted meanwhile stays.
func (d *DB) LowerRevision(ctx context.Context, accountID, chat string, noted, actual uint32) error {
	return d.note(ctx, `UPDATE chats SET revision = $4 WHERE account_id = $1 AND chat = $2 AND revision = $3`,
		accountID, chat, noted, actual)
}

func (d *DB) note(ctx context.Context, statement string, args ...any) error {
	if _, err := d.db.Exec(ctx, statement, args...); err != nil {
		return fmt.Errorf("note the state of the chat: %w", err)
	}
	return nil
}

// Chat returns what is known of a chat: nothing but zeros if no message has told.
func (d *DB) Chat(ctx context.Context, accountID, chat string) (Chat, error) {
	var c Chat
	err := d.db.QueryRow(ctx,
		`SELECT revision, expire_timer, expire_version FROM chats WHERE account_id = $1 AND chat = $2`, accountID, chat,
	).Scan(&c.Revision, &c.Timer, &c.TimerVersion)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return Chat{}, fmt.Errorf("read the state of the chat: %w", err)
	}
	return c, nil
}
