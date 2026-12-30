package store

import (
	"context"
	"math"
	"testing"
)

// stateOf is a chat of the account "a" without the number of its notes.
func stateOf(d *DB, chat string) (Chat, error) {
	c, err := d.Chat(context.Background(), "a", chat)
	c.Notes = 0
	return c, err
}

func TestNote(t *testing.T) {
	type note struct{ revision, timer, version uint32 }
	for name, c := range map[string]struct {
		notes []note
		want  Chat
	}{
		"nothing known":                         {nil, Chat{}},
		"the first":                             {[]note{{3, 60, 2}}, Chat{Revision: 3, Timer: 60, TimerVersion: 2}},
		"a later one":                           {[]note{{3, 60, 2}, {4, 90, 3}}, Chat{Revision: 4, Timer: 90, TimerVersion: 3}},
		"an older revision":                     {[]note{{4, 60, 2}, {3, 90, 3}}, Chat{Revision: 4, Timer: 90, TimerVersion: 3}},
		"an older timer":                        {[]note{{3, 60, 2}, {4, 90, 1}}, Chat{Revision: 4, Timer: 60, TimerVersion: 2}},
		"the timer switched off":                {[]note{{3, 60, 2}, {3, 0, 3}}, Chat{Revision: 3, Timer: 0, TimerVersion: 3}},
		"without a version, over one with":      {[]note{{0, 60, 2}, {0, 90, 0}}, Chat{Revision: 0, Timer: 60, TimerVersion: 2}},
		"without a version, over one without":   {[]note{{0, 60, 0}, {0, 90, 0}}, Chat{Revision: 0, Timer: 90, TimerVersion: 0}},
		"with a version, over one without":      {[]note{{0, 60, 0}, {0, 90, 1}}, Chat{Revision: 0, Timer: 90, TimerVersion: 1}},
		"switched off without a version":        {[]note{{0, 60, 0}, {0, 0, 0}}, Chat{}},
		"the largest numbers a sender can give": {[]note{{math.MaxUint32, math.MaxUint32, math.MaxUint32}}, Chat{Revision: math.MaxUint32, Timer: math.MaxUint32, TimerVersion: math.MaxUint32}},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, d := context.Background(), TestDB(t)
			must(t, d.Note(ctx, "a", "other", 9, 9, 9))
			must(t, d.Note(ctx, "b", "chat", 9, 9, 9))
			for _, n := range c.notes {
				must(t, d.Note(ctx, "a", "chat", n.revision, n.timer, n.version))
			}
			if got, err := stateOf(d, "chat"); err != nil || got != c.want {
				t.Errorf("Chat = %+v, %v, want %+v", got, err, c.want)
			}
		})
	}
}

func TestNoteRevision(t *testing.T) {
	ctx, d := context.Background(), TestDB(t)
	for _, revision := range []uint32{3, 5, 4} {
		must(t, d.NoteRevision(ctx, "a", "new", revision))
	}
	must(t, d.Note(ctx, "a", "timer", 1, 60, 0))
	must(t, d.NoteRevision(ctx, "a", "timer", 2))
	for chat, want := range map[string]Chat{"new": {Revision: 5}, "timer": {Revision: 2, Timer: 60}} {
		if got, err := stateOf(d, chat); err != nil || got != want {
			t.Errorf("Chat(%s) = %+v, %v, want %+v", chat, got, err, want)
		}
	}
}

// Every note counts, also one the higher false revision hides.
func TestLowerRevision(t *testing.T) {
	ctx := context.Background()
	for name, c := range map[string]struct {
		meanwhile func(d *DB) error // between the read and the lowering
		lowered   bool
		revision  uint32
	}{
		"nothing noted meanwhile": {func(*DB) error { return nil }, true, 3},
		"a higher revision":       {func(d *DB) error { return d.NoteRevision(ctx, "a", "c", 200) }, false, 200},
		"a real one":              {func(d *DB) error { return d.NoteRevision(ctx, "a", "c", 5) }, false, 100},
		"a real one with a timer": {func(d *DB) error { return d.Note(ctx, "a", "c", 5, 60, 2) }, false, 100},
		"in another chat":         {func(d *DB) error { return d.NoteRevision(ctx, "a", "other", 5) }, true, 3},
	} {
		t.Run(name, func(t *testing.T) {
			d := TestDB(t)
			must(t, d.Note(ctx, "a", "c", 100, 60, 2))
			noted, err := d.Chat(ctx, "a", "c")
			must(t, err)
			must(t, c.meanwhile(d))
			if lowered, err := d.LowerRevision(ctx, "a", "c", noted, 3); err != nil || lowered != c.lowered {
				t.Errorf("LowerRevision = %v, %v, want %v", lowered, err, c.lowered)
			}
			if got, err := stateOf(d, "c"); err != nil || got != (Chat{Revision: c.revision, Timer: 60, TimerVersion: 2}) {
				t.Errorf("Chat = %+v, %v, want revision %d", got, err, c.revision)
			}
		})
	}
}
