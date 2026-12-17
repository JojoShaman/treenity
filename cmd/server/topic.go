package main

import (
	"errors"
	"sync"
	"treenity/protocol"
)

type Topic struct {
	mu       sync.RWMutex
	name     string
	storage  []Message
	filter   PrefixFilter
	requests chan protocol.Request
	server   *Server
}

func CreateTopic(request protocol.CreateReq, s *Server) error {
	t := &Topic{
		name:     request.Topic,
		filter:   PrefixFilter{root: newNode()},
		requests: make(chan protocol.Request, 1),
		server:   s}
	s.mu.Lock()
	_, exists := s.topics[request.Topic]
	if !exists {
		s.topics[request.Topic] = t
		s.t_list = append(s.t_list, t.name)
	}
	s.mu.Unlock()
	if exists {
		Reply(request.PID, int(protocol.StatusClient),
			"error: topic already exists")
		return errors.New("error: topic already exists")
	}
	if err := Reply(request.PID, 0, "topic created"); err != nil {
		return err
	}
	return nil
}
