package store

import (
	"context"
	"fmt"
	"time"
)

// LinkState is what the database knows of a linked account's connection.
type LinkState struct {
	AccountID                   string
	Suspended, LoggedOut, Ready bool
}

// LinkStates returns the state of every binding.
func (d *DB) LinkStates(ctx context.Context) ([]LinkState, error) {
	rows, err := d.db.Query(ctx, `
		SELECT b.account_id, s.account_id IS NOT NULL, b.logged_out_at IS NOT NULL, b.ready_at IS NOT NULL
		  FROM bindings b LEFT JOIN suspended s USING (account_id)`)
	if err != nil {
		return nil, fmt.Errorf("list the states of the links: %w", err)
	}
	defer rows.Close()
	var out []LinkState
	for rows.Next() {
		var s LinkState
		if err := rows.Scan(&s.AccountID, &s.Suspended, &s.LoggedOut, &s.Ready); err != nil {
			return nil, fmt.Errorf("list the states of the links: %w", err)
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list the states of the links: %w", err)
	}
	return out, nil
}

// backlogQuery goes from each account with waiting events to the next one in the index,
// and reads the first event of each, however many wait.
const backlogQuery = `
	WITH RECURSIVE oldest AS (
		(SELECT account_id, created_at FROM outbox
		  WHERE delivered_at IS NULL AND parked_at IS NULL
		  ORDER BY account_id, id LIMIT 1)
		UNION ALL
		SELECT next.account_id, next.created_at FROM oldest, LATERAL (
			SELECT account_id, created_at FROM outbox
			 WHERE delivered_at IS NULL AND parked_at IS NULL AND account_id > oldest.account_id
			 ORDER BY account_id, id LIMIT 1) next
	)
	SELECT coalesce(greatest(extract(epoch FROM now() - min(oldest.created_at)), 0), 0)::float8,
	       (SELECT count(*) FROM outbox WHERE parked_at IS NOT NULL)
	  FROM oldest LEFT JOIN bindings b USING (account_id) LEFT JOIN suspended s USING (account_id)
	 WHERE b.confirmed_at IS NOT NULL OR (b.account_id IS NULL AND s.account_id IS NULL)`

// Backlog says how long the oldest event has waited that may be delivered, 0 if there is
// none, and how many events are parked.
//
// Left out are the events that wait on purpose: those of an account that is not confirmed,
// and those of a suspended one without a link, which is how an account is that moves
// elsewhere. The events of a suspended account with a link are delivered like any others.
func (d *DB) Backlog(ctx context.Context) (oldest time.Duration, parked int64, err error) {
	var seconds float64
	if err := d.db.QueryRow(ctx, backlogQuery).Scan(&seconds, &parked); err != nil {
		return 0, 0, fmt.Errorf("look at the outbox: %w", err)
	}
	return time.Duration(seconds * float64(time.Second)), parked, nil
}
