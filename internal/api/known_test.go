package api

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/dialogbrain/signal-bridge/internal/session"
	"github.com/dialogbrain/signal-bridge/internal/signal"
)

var someACI = uuid.MustParse("11111111-1111-4111-8111-111111111111")

// fakeKnown plays the pairer, the lookups, the process and, as accounts, the accounts. It
// keeps the last call and answers what it is told to.
type fakeKnown struct {
	called []any
	// limit is how much time the last call was given, 0 for no limit.
	limit    time.Duration
	err      error
	starting bool
	resolved signal.Resolved
	member   session.Member

	pairing signal.PairState
	// afterCancel is the pairing once it was cancelled.
	afterCancel signal.PairState
	state       session.State
	health      session.Health
	healthErr   error
	process     ProcessHealth
	metrics     session.Metrics
	contact     signal.Contact
	group       signal.Group
}

func (f *fakeKnown) call(ctx context.Context, args ...any) error {
	f.called, f.limit = args, 0
	if end, ok := ctx.Deadline(); ok {
		f.limit = time.Until(end)
	}
	return f.err
}

func (f *fakeKnown) Start(ctx context.Context, id string) (signal.PairState, error) {
	return f.pairing, f.call(ctx, "pair", id)
}

func (f *fakeKnown) State(string) signal.PairState { return f.pairing }

func (f *fakeKnown) Cancel(id string) {
	_ = f.call(context.Background(), "cancel", id)
	f.pairing = f.afterCancel
}

func (f *fakeKnown) Resolve(ctx context.Context, id, number string) (signal.Resolved, error) {
	return f.resolved, f.call(ctx, "resolve", id, number)
}

func (f *fakeKnown) Contact(ctx context.Context, id, aci string) (*signal.Contact, error) {
	return &f.contact, f.call(ctx, "contact", id, aci)
}

func (f *fakeKnown) Group(ctx context.Context, id, gid string) (*signal.Group, error) {
	return &f.group, f.call(ctx, "group", id, gid)
}

func (f *fakeKnown) AddMember(ctx context.Context, id, gid, member string) (session.Member, error) {
	return f.member, f.call(ctx, "add member", id, gid, member)
}

func (f *fakeKnown) Health(ctx context.Context) ProcessHealth {
	_ = f.call(ctx, "process")
	return f.process
}

func (f *fakeKnown) Metrics(ctx context.Context) session.Metrics {
	_ = f.call(ctx, "metrics")
	return f.metrics
}

type accounts struct{ f *fakeKnown }

func (a accounts) call(args ...any) error { return a.f.call(context.Background(), args...) }

func (a accounts) Ready() error {
	if a.f.starting {
		return session.ErrStarting
	}
	return nil
}

func (a accounts) Connect(id string) error         { return a.call("connect", id) }
func (a accounts) Disconnect(id string) error      { return a.call("disconnect", id) }
func (a accounts) Logout(id string) error          { return a.call("logout", id) }
func (a accounts) Confirm(id string) error         { return a.call("confirm", id) }
func (a accounts) Rebind(from, to string) error    { return a.call("rebind", from, to) }
func (a accounts) Suspend(id, reason string) error { return a.call("suspend", id, reason) }
func (a accounts) Resume(id string) error          { return a.call("resume", id) }

func (a accounts) State(ctx context.Context, id string) (session.State, error) {
	return a.f.state, a.f.call(ctx, "state", id)
}

func (a accounts) Health(ctx context.Context, id string) (session.Health, error) {
	if a.f.healthErr != nil {
		return session.Health{}, a.f.healthErr
	}
	return a.f.health, a.f.call(ctx, "health", id)
}
