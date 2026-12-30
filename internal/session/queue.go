package session

import (
	"slices"
	"sync"
)

// maxSends is how many sends of one account run at once. Read and Typing are not
// counted: they are small, are worth nothing later, and must not keep messages waiting.
const maxSends = 8

// queue lets the sends of a chat go one after another, in the order in which they
// have entered, and those of different chats at once, up to maxSends of an account.
// The zero value is empty.
type queue struct {
	mu    sync.Mutex
	chats map[chatOf][]*place // the first of each has the chat's turn
	// running counts the places of an account that have their turn, and full are
	// those that have the chat's turn and wait for one of these to leave.
	running map[string]int
	full    map[string][]*place
}

type chatOf struct{ accountID, chat string }

// place is one in the queue. It has to leave, whether its turn has come or not.
type place struct {
	queue *queue
	chatOf
	// turn is closed when the turn has come.
	turn chan struct{}
	// files: it is of a message with files, which can take minutes.
	files bool
	// Guarded by queue.mu.
	running, left bool
}

func (q *queue) enter(accountID, chat string, files bool) *place {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.chats == nil {
		q.chats, q.running, q.full = map[chatOf][]*place{}, map[string]int{}, map[string][]*place{}
	}
	p := &place{queue: q, chatOf: chatOf{accountID, chat}, turn: make(chan struct{}), files: files}
	q.chats[p.chatOf] = append(q.chats[p.chatOf], p)
	if len(q.chats[p.chatOf]) == 1 {
		q.start(p)
	}
	return p
}

// start gives a place that is the first of its chat the turn, or lets it wait for
// the account. It needs queue.mu.
func (q *queue) start(p *place) {
	if q.running[p.accountID] >= maxSends {
		q.full[p.accountID] = append(q.full[p.accountID], p)
		return
	}
	q.running[p.accountID]++
	p.running = true
	close(p.turn)
}

// behindFiles says whether files are sent before the place: in its chat or, when the
// chat waits for the account, in any chat of it.
func (p *place) behindFiles() bool {
	q := p.queue
	q.mu.Lock()
	defer q.mu.Unlock()
	chat := q.chats[p.chatOf]
	if slices.ContainsFunc(chat[:slices.Index(chat, p)], func(before *place) bool { return before.files }) {
		return true
	} else if chat[0].running {
		return false
	}
	for of, places := range q.chats {
		if of.accountID == p.accountID && places[0].running && places[0].files {
			return true
		}
	}
	return false
}

// leave may be called again.
func (p *place) leave() {
	q := p.queue
	q.mu.Lock()
	defer q.mu.Unlock()
	if p.left {
		return
	}
	p.left = true
	if p.running {
		q.running[p.accountID]--
	}
	without(q.full, p.accountID, p)
	first := q.chats[p.chatOf][0] == p
	rest := without(q.chats, p.chatOf, p)
	if waiting := q.full[p.accountID]; len(waiting) > 0 && q.running[p.accountID] < maxSends {
		next := waiting[0]
		without(q.full, p.accountID, next)
		q.start(next)
	}
	if first && len(rest) > 0 {
		q.start(rest[0])
	}
	if q.running[p.accountID] == 0 {
		delete(q.running, p.accountID)
	}
}

// without takes p out of a list, and the list out of the map when it is empty.
func without[K comparable](lists map[K][]*place, key K, p *place) []*place {
	rest := slices.DeleteFunc(lists[key], func(other *place) bool { return other == p })
	if len(rest) == 0 {
		delete(lists, key)
	} else {
		lists[key] = rest
	}
	return rest
}
