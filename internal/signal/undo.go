package signal

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"

	"github.com/dialogbrain/signal-bridge/internal/logid"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

// holds says whether the device's keys are the ones that are stored.
func (p *Pairer) holds(creds Creds) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), databaseTimeout)
	defer cancel()
	stored, err := p.storedCreds(ctx, creds.ACI)
	return stored != nil && *stored == creds, err
}

// drop removes the device's keys and its binding, if these are the keys that are
// stored, and says whether they were.
func (p *Pairer) drop(creds Creds) (found bool, err error) {
	if found, err := p.holds(creds); err != nil || !found {
		return false, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), databaseTimeout)
	defer cancel()
	return true, p.forget(ctx, creds.ACI)
}

// storedCreds returns the credentials of the stored device, nil when there is
// none. It does not decode the keys: an error is always the database's.
func (p *Pairer) storedCreds(ctx context.Context, aci uuid.UUID) (*Creds, error) {
	deviceID, password, found, err := p.db.DeviceCreds(ctx, aci)
	if err != nil || !found {
		return nil, err
	}
	return &Creds{ACI: aci, DeviceID: deviceID, Password: password}, nil
}

// forget deletes the keys and the binding of a Signal account. The caller holds
// its lock.
func (p *Pairer) forget(ctx context.Context, aci uuid.UUID) error {
	return p.db.Txn(ctx, func(ctx context.Context) error {
		bound, err := p.db.ByACI(ctx, aci)
		if err == nil {
			err = p.db.Unbind(ctx, bound.AccountID)
		}
		if err != nil && !errors.Is(err, store.ErrNoBinding) {
			return err
		}
		if err := p.db.Signal().DeleteDevice(ctx, &signalstore.DeviceData{ACI: aci}); err != nil {
			return fmt.Errorf("delete the keys: %w", err)
		}
		return nil
	})
}

// CleanIncomplete removes what pairings left that ended with the process: every
// binding that is not ready, with its device and keys. Call it when the process
// starts, before anything is connected. It goes on after an error and returns all
// of them. No pairing starts before it has returned, whatever it returns.
func (p *Pairer) CleanIncomplete(ctx context.Context) error {
	defer func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.cleaned = true
	}()
	bindings, err := p.db.List(ctx)
	if err != nil {
		return err
	}
	var failed []error
	for _, b := range bindings {
		if b.ReadyAt == nil {
			if err := p.clean(ctx, b.ACI); err != nil {
				failed = append(failed, fmt.Errorf("clean up after a pairing: %w", err))
			}
		}
	}
	return errors.Join(failed...)
}

func (p *Pairer) clean(ctx context.Context, aci uuid.UUID) error {
	log := p.log.With().Str("aci", logid.Short(aci.String())).Logger()
	lockCtx, cancel := context.WithTimeout(ctx, p.cleanLockWait)
	defer cancel()
	unlock, err := p.db.LockACI(lockCtx, aci)
	if err != nil {
		if ctx.Err() == nil && lockCtx.Err() != nil {
			log.Warn().Msg("Unfinished pairing left alone: another process holds it")
			return nil
		}
		return err
	}
	defer unlock()
	// It may have been finished, or removed, before the lock was free.
	b, err := p.db.ByACI(ctx, aci)
	if errors.Is(err, store.ErrNoBinding) || err == nil && b.ReadyAt != nil {
		return nil
	} else if err != nil {
		return err
	}
	creds, err := p.storedCreds(ctx, aci)
	if err != nil {
		return err
	}
	if creds != nil {
		if err := p.tryUnlink(*creds); err != nil {
			log.Error().Err(logid.Error(err)).Msg("Device of an unfinished pairing not unlinked: it stays in the phone's list")
		}
	}
	return p.forget(ctx, aci)
}
