package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/google/uuid"
)

// Person is somebody on Signal. What is not known is zero.
type Person struct {
	ACI, PNI uuid.UUID
	Number   string
}

// Self returns who an account is on Signal, or fails with ErrNoBinding when it has
// no link, or no keys.
func (d *DB) Self(ctx context.Context, accountID string) (Person, error) {
	p, err := d.person(ctx, `
		SELECT d.aci_uuid, d.pni_uuid, d.number FROM bindings b JOIN signalmeow_device d ON d.aci_uuid = b.aci::text
		 WHERE b.account_id = $1`, accountID)
	if errors.Is(err, sql.ErrNoRows) {
		return Person{}, ErrNoBinding
	}
	return p, err
}

// Person looks somebody up by ACI, or else by PNI, among the people the library
// has stored for the Signal account. It is no error that they are not there.
//
// The library's own lookup creates the ones it does not find.
func (d *DB) Person(ctx context.Context, account, aci, pni uuid.UUID) (Person, error) {
	column, id := "aci_uuid", aci
	if aci == uuid.Nil {
		column, id = "pni_uuid", pni
	}
	p, err := d.person(ctx, `
		SELECT aci_uuid, pni_uuid, e164_number FROM signalmeow_recipients
		 WHERE account_id = $1 AND `+column+` = $2`, account.String(), id.String())
	if errors.Is(err, sql.ErrNoRows) {
		return Person{}, nil
	}
	return p, err
}

func (d *DB) person(ctx context.Context, query string, args ...any) (Person, error) {
	var aci, pni uuid.NullUUID
	var p Person
	if err := d.db.QueryRow(ctx, query, args...).Scan(&aci, &pni, &p.Number); err != nil {
		return Person{}, fmt.Errorf("look a person up: %w", err)
	}
	p.ACI, p.PNI = aci.UUID, pni.UUID
	return p, nil
}
