package main

import (
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"
)

type queue struct {
	messages []string
	waiters  []chan string
}

var (
	mu     sync.Mutex
	queues = make(map[string]*queue)
)

func getOrCreate(name string) *queue {
	if q, ok := queues[name]; ok {
		return q
	}
	q := &queue{}
	queues[name] = q

	return q
}

func handler(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Path[1:]
	if name == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	switch r.Method {
	case http.MethodPut:
		v := r.URL.Query().Get("v")
		if v == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		mu.Lock()
		q := getOrCreate(name)
		if len(q.waiters) > 0 {
			ch := q.waiters[0]
			q.waiters = q.waiters[1:]
			mu.Unlock()
			ch <- v
		} else {
			q.messages = append(q.messages, v)
			mu.Unlock()
		}

	case http.MethodGet:
		mu.Lock()
		q := getOrCreate(name)
		if len(q.messages) > 0 {
			msg := q.messages[0]
			q.messages = q.messages[1:]
			mu.Unlock()
			_, _ = w.Write([]byte(msg))

			return
		}

		timeoutStr := r.URL.Query().Get("timeout")
		if timeoutStr == "" {
			mu.Unlock()
			w.WriteHeader(http.StatusNotFound)

			return
		}

		secs, err := strconv.Atoi(timeoutStr)
		if err != nil || secs <= 0 {
			mu.Unlock()
			w.WriteHeader(http.StatusBadRequest)

			return
		}

		ch := make(chan string, 1)
		q.waiters = append(q.waiters, ch)
		mu.Unlock()

		select {
		case msg := <-ch:
			_, _ = w.Write([]byte(msg))
		case <-time.After(time.Duration(secs) * time.Second):
			mu.Lock()
			found := false
			for i, c := range q.waiters {
				if c == ch {
					q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
					found = true
					break
				}
			}

			mu.Unlock()
			if found {
				w.WriteHeader(http.StatusNotFound)
			} else {
				_, _ = w.Write([]byte(<-ch))
			}
		}

	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func main() {
	port := "8080"
	if len(os.Args) > 1 {
		port = os.Args[1]
	}

	http.HandleFunc("/", handler)
	fmt.Printf("Listening on port %s\n", port)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}
