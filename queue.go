package main

import (
	"errors"
	"sync"
)

type Queue struct {
	mu        sync.Mutex
	procs     map[string]chan Message
	emetteurs map[string]string
}

func (q *Queue) Ajouter(id string) (<-chan Message, chan<- Message, error) {
	q.mu.Lock()
	defer q.mu.Unlock()

	_, ok := q.procs[id]
	if ok {
		return nil, nil, errors.New("le processus " + id + " existe deja")
	}

	in := make(chan Message, 10)
	for autre, c := range q.procs {
		c <- Message{message: id, status: "new"}
		in <- Message{message: autre, status: "new"}
	}
	q.procs[id] = in

	out := make(chan Message)
	go q.Ecouter(id, out)
	return in, out, nil
}

func (q *Queue) Ecouter(id string, out <-chan Message) {
	for m := range out {
		q.mu.Lock()
		switch m.status {
		case "put":
			dest, ok := q.procs[m.destinataire]
			if ok {
				q.emetteurs[m.id] = id
				dest <- m
			} else {
				q.envoyer(id, Message{message: "processus inconnu : " + m.destinataire, id: m.id, status: "error"})
			}
		case "ok", "error":
			emetteur := q.emetteurs[m.id]
			delete(q.emetteurs, m.id)
			q.envoyer(emetteur, m)
		case "kill":
			q.envoyer(m.destinataire, m)
			delete(q.procs, m.destinataire)
		}
		q.mu.Unlock()
	}
}

func (q *Queue) envoyer(id string, m Message) {
	c, ok := q.procs[id]
	if ok {
		c <- m
	}
}
