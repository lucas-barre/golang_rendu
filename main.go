package main

import (
	"fmt"
	"sync"
)

func main() {
	q := Queue{procs: make(map[string]chan Message), emetteurs: make(map[string]string)}
	var wg sync.WaitGroup

	lancer := func(id string, proc func(<-chan Message, chan<- Message)) {
		in, out, err := q.Ajouter(id)
		if err != nil {
			fmt.Println("[main]", err)
			return
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			proc(in, out)
		}()
	}

	lancer("premier_proc", premier_proc)
	lancer("parser", parser)
	lancer("tueur", tueur)
	lancer("parser", parser)

	wg.Wait()
	fmt.Println("[main] fin")
}
