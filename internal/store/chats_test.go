package store

import (
	"context"
	"errors"
	"math"
	"testing"
)

func TestNote(t *testing.T) {
	type note struct{ revision, timer, version uint32 }
	for name, c := range map[string]struct {
		notes []note
		want  Chat
	}{
		"nothing known":                         {nil, Chat{}},
		"the first":                             {[]note{{3, 60, 2}}, Chat{3, 60, 2}},
		"a later one":                           {[]note{{3, 60, 2}, {4, 90, 3}}, Chat{4, 90, 3}},
		"an older revision":                     {[]note{{4, 60, 2}, {3, 90, 3}}, Chat{4, 90, 3}},
		"an older timer":                        {[]note{{3, 60, 2}, {4, 90, 1}}, Chat{4, 60, 2}},
		"the timer switched off":                {[]note{{3, 60, 2}, {3, 0, 3}}, Chat{3, 0, 3}},
		"without a version, over one with":      {[]note{{0, 60, 2}, {0, 90, 0}}, Chat{0, 60, 2}},
		"without a version, over one without":   {[]note{{0, 60, 0}, {0, 90, 0}}, Chat{0, 90, 0}},
		"with a version, over one without":      {[]note{{0, 60, 0}, {0, 90, 1}}, Chat{0, 90, 1}},
		"switched off without a version":        {[]note{{0, 60, 0}, {0, 0, 0}}, Chat{}},
		"the largest numbers a sender can give": {[]note{{math.MaxUint32, math.MaxUint32, math.MaxUint32}}, Chat{math.MaxUint32, math.MaxUint32, math.MaxUint32}},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, d := context.Background(), TestDB(t)
			must(t, d.Note(ctx, "a", "other", 9, 9, 9))
			must(t, d.Note(ctx, "b", "chat", 9, 9, 9))
			for _, n := range c.notes {
				must(t, d.Note(ctx, "a", "chat", n.revision, n.timer, n.version))
			}
			if got, err := d.Chat(ctx, "a", "chat"); err != nil || got != c.want {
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
		if got, err := d.Chat(ctx, "a", chat); err != nil || got != want {
			t.Errorf("Chat(%s) = %+v, %v, want %+v", chat, got, err, want)
		}
	}
}

func TestLowerRevision(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	for _, step := range []struct{ noted, lowered, want uint32 }{
		{100, 100, 3},
		{200, 100, 200}, // noted meanwhile
	} {
		if err := errors.Join(d.Note(ctx, "a", "c", step.noted, 60, 2), d.LowerRevision(ctx, "a", "c", step.lowered, 3)); err != nil {
			t.Fatal(err)
		}
		if got, err := d.Chat(ctx, "a", "c"); err != nil || got != (Chat{step.want, 60, 2}) {
			t.Errorf("Chat = %+v, %v, want revision %d", got, err, step.want)
		}
	}
}
