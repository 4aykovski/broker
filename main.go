package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"
)

const (
	defaultPort = 8000

	putQueuePathName = "PUT /{topic_name}"
	getQueuePathName = "GET /{topic_name}"
)

func main() {
	port := flag.Int64("port", defaultPort, "port that will be used for serve http")

	flag.Parse()

	brokerServer := newBrokerServer()

	mux := http.NewServeMux()
	mux.HandleFunc(putQueuePathName, brokerServer.PutQueueHandler)
	mux.HandleFunc(getQueuePathName, brokerServer.GetQueueHandler)

	if err := http.ListenAndServe(fmt.Sprintf(":%d", *port), mux); err != nil {
		if errors.Is(err, http.ErrServerClosed) {
			return
		}
		panic(err)
	}
}

type topic struct {
	mu       *sync.RWMutex
	messages []string
	waiters  []chan string
}

func newTopic() *topic {
	return &topic{
		mu:       &sync.RWMutex{},
		messages: make([]string, 0, 10),
		waiters:  make([]chan string, 0, 10),
	}
}

func (t *topic) push(message string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.waiters) > 0 {
		waiter := t.waiters[0]
		t.waiters = t.waiters[1:]

		select {
		case waiter <- message:
		default:
			t.messages = append(t.messages, message)
		}
		return
	}

	t.messages = append(t.messages, message)
}

func (t *topic) pop(ctx context.Context, timeout time.Duration) string {
	t.mu.Lock()

	if len(t.messages) > 0 {
		message := t.messages[0]
		t.messages = t.messages[1:]
		t.mu.Unlock()
		return message
	}

	waiter := make(chan string, 1)
	t.waiters = append(t.waiters, waiter)
	t.mu.Unlock()

	select {
	case message := <-waiter:
		return message
	case <-time.After(timeout):
		t.removeWaiter(waiter)
		select {
		case message := <-waiter:
			return message
		default:
			return ""
		}
	case <-ctx.Done():
		return ""
	}
}

func (t *topic) removeWaiter(waiter chan string) {
	t.mu.Lock()
	defer t.mu.Unlock()

	for i, w := range t.waiters {
		if w == waiter {
			t.waiters = append(t.waiters[:i], t.waiters[i+1:]...)
			break
		}
	}
}

type brokerServer struct {
	topics map[string]*topic
	mu     *sync.RWMutex
}

func newBrokerServer() *brokerServer {
	return &brokerServer{
		topics: make(map[string]*topic),
		mu:     &sync.RWMutex{},
	}
}

func (s *brokerServer) PutQueueHandler(w http.ResponseWriter, r *http.Request) {
	message := r.URL.Query().Get("v")
	if message == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	topicName := s.getTopicName(r)

	t := s.getOrCreateTopic(topicName)
	t.push(message)
}

func (s *brokerServer) GetQueueHandler(w http.ResponseWriter, r *http.Request) {
	timeout, err := parseDuration(r.URL.Query().Get("timeout"))
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	topicName := s.getTopicName(r)

	t := s.getOrCreateTopic(topicName)

	message := t.pop(r.Context(), timeout)
	if message == "" {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	w.Write([]byte(message))
}

func (s *brokerServer) getOrCreateTopic(name string) *topic {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.topics[name]
	if !ok {
		t = newTopic()
		s.topics[name] = t
	}
	return t
}

func (s *brokerServer) getTopicName(r *http.Request) string {
	return r.PathValue("topic_name")
}

func parseDuration(secondsStr string) (time.Duration, error) {
	if secondsStr == "" {
		return time.Minute, nil
	}
	seconds, err := strconv.Atoi(secondsStr)
	if err != nil {
		return 0, fmt.Errorf("invalid duration: %w", err)
	}
	return time.Duration(seconds) * time.Second, nil
}
