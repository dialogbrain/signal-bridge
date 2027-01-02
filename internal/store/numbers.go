package store

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"
	"go.mau.fi/util/dbutil"
)

// Signal gives a phone number a PNI that stays with it, whoever has the number. So what is stored
// of a number and its PNI can be about somebody who had it earlier.

// PeopleWithNumber returns the ACIs of all the people stored with a phone number.
func (k *DeviceKeys) PeopleWithNumber(ctx context.Context, number string) ([]uuid.UUID, error) {
	rows, err := k.queries.Query(ctx, `
		SELECT aci_uuid FROM signalmeow_recipients
		 WHERE account_id = $1 AND e164_number = $2 AND aci_uuid IS NOT NULL ORDER BY aci_uuid`, k.Device.ACI.String(), number)
	list, err := dbutil.NewRowIterWithError(rows, dbutil.ScanSingleColumn[uuid.UUID], err).AsList()
	if err != nil {
		return nil, fmt.Errorf("look a number up: %w", err)
	}
	return list, nil
}

// IsOwnNumber says whether a phone number is the account's.
func (k *DeviceKeys) IsOwnNumber(ctx context.Context, number string) (own bool, err error) {
	// Not from the Device: the library changes its number when it likes.
	err = k.queries.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM signalmeow_device WHERE aci_uuid = $1 AND number = $2)`,
		k.Device.ACI.String(), number).Scan(&own)
	if err != nil {
		return false, fmt.Errorf("look the own number up: %w", err)
	}
	return own, nil
}

// PersonWithPNI returns the ACI linked with a PNI, or uuid.Nil if there is none. For the
// account's own PNI that is the account.
func (k *DeviceKeys) PersonWithPNI(ctx context.Context, pni uuid.UUID) (aci uuid.UUID, own bool, err error) {
	err = k.queries.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM signalmeow_device WHERE aci_uuid = $1 AND pni_uuid = $2)`,
		k.Device.ACI.String(), pni.String()).Scan(&own)
	if err != nil {
		return uuid.Nil, false, fmt.Errorf("look the own PNI up: %w", err)
	} else if own {
		return k.Device.ACI, true, nil
	}
	p, err := (&DB{db: k.queries}).Person(ctx, k.Device.ACI, uuid.Nil, pni)
	return p.ACI, false, err
}

// SetNumber stores that a number and its PNI belong to each other, and to the person with the
// ACI, or to nobody known when that is uuid.Nil. Anybody else linked with the PNI is so no more,
// but stays as they are otherwise.
func (k *DeviceKeys) SetNumber(ctx context.Context, aci, pni uuid.UUID, number string) error {
	err := k.Device.DoContactTxn(ctx, func(ctx context.Context) error {
		// The library would take the two for one person, with the name of the other.
		if _, err := k.queries.Exec(ctx, `
			UPDATE signalmeow_recipients SET pni_uuid = NULL
			 WHERE account_id = $1 AND pni_uuid = $2 AND aci_uuid IS NOT NULL AND aci_uuid <> $3`,
			k.Device.ACI.String(), pni.String(), aci.String()); err != nil {
			return err
		}
		_, err := k.Device.RecipientStore.LoadAndUpdateRecipient(ctx, aci, pni, func(p *types.Recipient) (changed bool, err error) {
			changed = p.PNI != pni || p.E164 != number
			p.PNI, p.E164 = pni, number // the library does not replace another PNI by itself
			return changed, nil
		})
		return err
	})
	if err != nil {
		return fmt.Errorf("store a number: %w", err)
	}
	return nil
}
