package main

import (
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// fifo — минимальная std::queue: push в хвост, pop с головы, без роста слайса.
type fifo[T any] struct {
	head, tail *fifoNode[T]
}

type fifoNode[T any] struct {
	v    T
	next *fifoNode[T]
}

func (q *fifo[T]) push(v T) {
	n := &fifoNode[T]{v: v}
	if q.tail == nil {
		q.head, q.tail = n, n
		return
	}
	q.tail.next = n
	q.tail = n
}

func (q *fifo[T]) pushFront(v T) {
	n := &fifoNode[T]{v: v, next: q.head}
	q.head = n
	if q.tail == nil {
		q.tail = n
	}
}

func (q *fifo[T]) pop() (T, bool) {
	if q.head == nil {
		var z T
		return z, false
	}
	v := q.head.v
	q.head = q.head.next
	if q.head == nil {
		q.tail = nil
	}
	return v, true
}

func (q *fifo[T]) empty() bool { return q.head == nil }

func (q *fifo[T]) remove(v T, eq func(a, b T) bool) {
	if q.head == nil {
		return
	}
	if eq(q.head.v, v) {
		q.pop()
		return
	}
	for p := q.head; p.next != nil; p = p.next {
		if eq(p.next.v, v) {
			n := p.next
			p.next = n.next
			if n == q.tail {
				q.tail = p
			}
			return
		}
	}
}

// waiter — ожидающий GET-клиент; done закрывается при таймауте.
type waiter struct {
	ch   chan string
	done chan struct{}
}

type queue struct {
	msgs    fifo[string]
	waiters fifo[*waiter]
}

type broker struct {
	mu sync.Mutex
	qs map[string]*queue
}

func newBroker() *broker {
	return &broker{qs: make(map[string]*queue)}
}

func (b *broker) q(name string) *queue {
	if q, ok := b.qs[name]; ok {
		return q
	}
	q := &queue{}
	b.qs[name] = q
	return q
}

func (b *broker) put(name, msg string) {
	b.mu.Lock()
	q := b.q(name)
	if !q.waiters.empty() {
		waiter, _ := q.waiters.pop()
		b.mu.Unlock()
		select {
		case waiter.ch <- msg:
		case <-waiter.done:
			b.mu.Lock()
			b.q(name).msgs.pushFront(msg)
			b.mu.Unlock()
		}
		return
	}
	q.msgs.push(msg)
	b.mu.Unlock()
}

func (b *broker) get(name string, timeout time.Duration) (string, bool) {
	b.mu.Lock()
	q := b.q(name)
	if msg, ok := q.msgs.pop(); ok {
		b.mu.Unlock()
		return msg, true
	}
	if timeout == 0 {
		b.mu.Unlock()
		return "", false
	}
	w := &waiter{ch: make(chan string, 1), done: make(chan struct{})}
	q.waiters.push(w)
	b.mu.Unlock()

	select {
	case msg := <-w.ch:
		return msg, true
	case <-time.After(timeout):
		close(w.done)
		b.mu.Lock()
		q.waiters.remove(w, func(a, b *waiter) bool { return a == b })
		b.mu.Unlock()
		return "", false
	}
}

func (b *broker) serveHTTP(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimPrefix(r.URL.Path, "/")
	if name == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	switch r.Method {
	case http.MethodPut:
		if r.URL.Query().Get("v") == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		b.put(name, r.URL.Query().Get("v"))
		w.WriteHeader(http.StatusOK)
	case http.MethodGet:
		var timeout time.Duration
		if t := r.URL.Query().Get("timeout"); t != "" {
			n, err := strconv.Atoi(t)
			if err != nil || n < 0 {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			timeout = time.Duration(n) * time.Second
		}
		if msg, ok := b.get(name, timeout); ok {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(msg))
		} else {
			w.WriteHeader(http.StatusNotFound)
		}
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func main() {
	if len(os.Args) < 2 {
		os.Exit(1)
	}
	b := newBroker()
	if err := http.ListenAndServe(os.Args[1], http.HandlerFunc(b.serveHTTP)); err != nil {
		os.Exit(1)
	}
}
