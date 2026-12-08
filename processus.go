package main

import (
	"encoding/json"
	"fmt"
	"time"
)

type Message struct {
	message      string
	id           string
	destinataire string
	status       string
}

var villes = []string{
	`{"ville": "Paris", "pays": "France", "population": 2102650, "langue": "français", "monnaie": "EUR", "latitude": 48.8566, "longitude": 2.3522, "capitale": true}`,
	`{"ville": "Berlin", "pays": "Allemagne", "population": 3700000, "langue": "allemand", "monnaie": "EUR", "latitude": 52.5200, "longitude": 13.4050, "capitale": true}`,
	`{"ville": "Madrid", "pays": "Espagne", "population": 3400000, "langue": "espagnol", "monnaie": "EUR", "latitude": 40.4168, "longitude": -3.7038, "capitale": true}`,
	`{"ville": "Rome", "pays": "Italie", "population": 2800000, "langue": "italien", "monnaie": "EUR", "latitude": 41.9028, "longitude": 12.4964, "capitale": true}`,
	`{"ville": "Lisbonne", "pays": "Portugal", "population": 550000, "langue": "portugais", "monnaie": "EUR", "latitude": 38.7223, "longitude": -9.1393, "capitale": true}`,
	`{"ville": "Amsterdam", "pays": "Pays-Bas", "population": 930000, "langue": "néerlandais", "monnaie": "EUR", "latitude": 52.3676, "longitude": 4.9041, "capitale": true}`,
	`{"ville": "Vienne", "pays": "Autriche", "population": 2000000, "langue": "allemand", "monnaie": "EUR", "latitude": 48.2082, "longitude": 16.3738, "capitale": true}`,
	`{"ville": "Prague", "pays": "République tchèque", "population": 1400000, "langue": "tchèque", "monnaie": "CZK", "latitude": 50.0755, "longitude": 14.4378, "capitale": true}`,
	`{"ville": "Stockholm", "pays": "Suède", "population": 1000000, "langue": "suédois", "monnaie": "SEK", "latitude": 59.3293, "longitude": 18.0686, "capitale": true}`,
	`{"ville": "Athènes", "pays": "Grèce", "population": 650000, "langue": "grec", "monnaie": "EUR", "latitude": 37.9838, "longitude": 23.7275, "capitale": true}`,
}

func premier_proc(in <-chan Message, out chan<- Message) {
	defer close(out)
	procs := make(map[string]bool)
	attente := make(map[string]bool)
	tick := time.Tick(3 * time.Second)
	i := 0

	for {
		select {
		case m := <-in:
			switch m.status {
			case "new":
				procs[m.message] = true
			case "ok":
				fmt.Println("[premier_proc] message", m.id, "recu")
				delete(attente, m.id)
			case "error":
				fmt.Println("[premier_proc] erreur message", m.id, ":", m.message)
				delete(attente, m.id)
			case "kill":
				fmt.Println("[premier_proc] fin")
				return
			}
		case <-tick:
			if procs["parser"] {
				id := fmt.Sprintf("msg-%d", i)
				attente[id] = true
				out <- Message{message: villes[i%len(villes)], id: id, destinataire: "parser", status: "put"}
				i++
			}
		}
	}
}

func parser(in <-chan Message, out chan<- Message) {
	defer close(out)
	procs := make(map[string]bool)

	for m := range in {
		switch m.status {
		case "new":
			procs[m.message] = true
		case "kill":
			fmt.Println("[parser] fin")
			return
		case "put":
			var data map[string]interface{}
			err := json.Unmarshal([]byte(m.message), &data)
			if err != nil {
				out <- Message{message: err.Error(), id: m.id, destinataire: "", status: "error"}
			} else {
				fmt.Println("[parser]", data)
				out <- Message{id: m.id, status: "ok"}
			}
		}
	}
}

func tueur(in <-chan Message, out chan<- Message) {
	defer close(out)
	procs := make(map[string]bool)
	fin := time.After(15 * time.Second)

	for {
		select {
		case m := <-in:
			if m.status == "new" {
				procs[m.message] = true
			}
		case <-fin:
			for id := range procs {
				fmt.Println("[tueur] kill", id)
				out <- Message{destinataire: id, status: "kill"}
			}
			return
		}
	}
}
