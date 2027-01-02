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

// Links is who was linked with a phone number, and with any PNI, when it was read.
type Links struct {
	// WithNumber has the ACIs of all the people stored with the number.
	WithNumber []uuid.UUID
	byPNI      map[uuid.UUID]uuid.UUID
}

// Links reads them. All PNIs, because that of the number is not known before Signal is asked.
func (k *DeviceKeys) Links(ctx context.Context, number string) (Links, error) {
	l := Links{byPNI: make(map[uuid.UUID]uuid.UUID)}
	rows, err := k.queries.Query(ctx, `
		SELECT aci_uuid, pni_uuid, e164_number = $2 FROM signalmeow_recipients
		 WHERE account_id = $1 AND aci_uuid IS NOT NULL AND (e164_number = $2 OR pni_uuid IS NOT NULL) ORDER BY aci_uuid`,
		k.Device.ACI.String(), number)
	err = dbutil.NewRowIterWithError(rows, func(row dbutil.Scannable) (struct{}, error) {
		var aci uuid.UUID
		var pni uuid.NullUUID
		var has bool
		err := row.Scan(&aci, &pni, &has)
		if has {
			l.WithNumber = append(l.WithNumber, aci)
		}
		if pni.Valid {
			l.byPNI[pni.UUID] = aci
		}
		return struct{}{}, err
	}, err).Iter(func(struct{}) (bool, error) { return true, nil })
	if err != nil {
		return Links{}, fmt.Errorf("look a number up: %w", err)
	}
	return l, nil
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

// SetNumber stores Signal's answer: a number and its PNI belong to each other, and to the person
// with the ACI, or to nobody known when that is uuid.Nil. before is from before the question.
//
// Somebody who was linked with the PNI then is so no more, and when Signal has named the owner,
// whoever else had the number loses it too. They stay as they are otherwise. But a link with the
// PNI that has come since is the proof of its owner, which is newer than the answer: it stays.
func (k *DeviceKeys) SetNumber(ctx context.Context, before Links, aci, pni uuid.UUID, number string) error {
	err := k.Device.DoContactTxn(ctx, func(ctx context.Context) error {
		linked, _, err := k.PersonWithPNI(ctx, pni)
		if err != nil {
			return err
		}
		if linked != uuid.Nil && linked != aci {
			if linked == before.byPNI[pni] {
				// The library would take the two for one person, with the name of the other.
				if _, err := k.queries.Exec(ctx, `UPDATE signalmeow_recipients SET pni_uuid = NULL WHERE account_id = $1 AND aci_uuid = $2`,
					k.Device.ACI.String(), linked.String()); err != nil {
					return err
				}
			} else if aci != uuid.Nil {
				return nil
			}
		}
		for _, former := range before.WithNumber {
			if aci == uuid.Nil || former == aci {
				continue
			}
			if _, err := k.queries.Exec(ctx, `
				UPDATE signalmeow_recipients SET e164_number = '' WHERE account_id = $1 AND aci_uuid = $2 AND e164_number = $3`,
				k.Device.ACI.String(), former.String(), number); err != nil {
				return err
			}
		}
		_, err = k.Device.RecipientStore.LoadAndUpdateRecipient(ctx, aci, pni, func(p *types.Recipient) (changed bool, err error) {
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
