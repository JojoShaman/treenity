package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"
	"treenity/protocol"
)

func HandleRequest(
	req protocol.Request, s *Server) {
	switch r := req.(type) {
	case protocol.CreateReq:
		handleCreate(r, s)
	case protocol.ProduceReq:
		handleProduce(r, s)
	case protocol.SubscribeReq:
		handleSubscribe(r, s)
	case protocol.CommitReq:
		handleCommit(r, s)
	case protocol.ListReq:
		handleList(r, s)
	case protocol.InfoReq:
		handleInfo(r, s)
	case protocol.DisconnectReq:
		handleDisconnect(r, s)
	case protocol.CheckReq:
		handleCheck(r, s)
	case protocol.HeartbeatReq:
		handleHeartbeat(r, s)
	default:
	}
}

func handleHeartbeat(r protocol.HeartbeatReq, s *Server) {
	s.mu.Lock()
	if c := s.clients.Get(r.Client); c != nil {
		c.LastSeen = time.Now()
	}
	s.mu.Unlock()
}

func handleCheck(r protocol.CheckReq, s *Server) {
	s.mu.RLock()
	_, exists := s.topics[r.Topic]
	s.mu.RUnlock()
	if !exists {
		Reply(r.PID, int(protocol.StatusClient), "topic not found")
		return
	}
	Reply(r.PID, int(protocol.StatusOK), "")
}

func handleDisconnect(r protocol.DisconnectReq, s *Server) {
	s.mu.Lock()
	client := s.clients.Get(r.Client)
	if client == nil {
		s.mu.Unlock()
		fmt.Fprintln(os.Stderr, "client not found")
		return
	}
	client.Connected = false
	t := s.topics[client.Topic]
	consumer := client.Consumer
	s.mu.Unlock()
	if t == nil {
		fmt.Fprintln(os.Stderr, "topic not found")
		return
	}
	t.requests <- disconnectMsg{DisconnectReq: r, consumer: consumer}
	fmt.Fprintf(os.Stderr, "%s disconnected\n", r.Client)
}

func handleCreate(
	r protocol.CreateReq, s *Server) {
	if !protocol.ValidName(r.Topic) {
		fmt.Fprintf(os.Stderr,
			"invalid topic name: %q\n", r.Topic)
		return
	}
	if err := CreateTopic(r, s); err != nil {
		fmt.Fprintf(os.Stderr,
			"create:%s\n", err)
	}
}

func handleProduce(
	r protocol.ProduceReq, s *Server) {
	if len(r.Key)+len(r.Value) > protocol.MaxMessageSize {
		Reply(r.PID,
			int(protocol.StatusClient),
			"message size too big")
		return
	}
	s.mu.Lock()
	t, exists := s.topics[r.Topic]
	s.mu.Unlock()
	if !exists {
		Reply(r.PID,
			int(protocol.StatusClient),
			"produce: topic not found")
		return
	}
	t.requests <- r
}

func handleList(r protocol.ListReq, s *Server) {
	s.mu.RLock()
	list := strings.Join(s.t_list, ",")
	s.mu.RUnlock()
	Reply(r.PID, int(protocol.StatusOK), list)
}

func BuildInfoJSON(info ClientInfo) (string, error) {
	msg, err := json.Marshal(info)
	if err != nil {
		return "", err
	}
	return string(msg), nil
}

func handleInfo(r protocol.InfoReq, s *Server) {
	s.mu.RLock()
	client := s.clients.Get(r.Client)
	var info ClientInfo
	if client != nil {
		info = ClientInfo{
			Client: client.Name,
			Topic:  client.Topic,
			Offset: client.Offset,
			Prefix: client.Prefix,
			IPC:    client.IPC,
		}
	}
	s.mu.RUnlock()
	if client == nil {
		Reply(r.PID, int(protocol.StatusClient),
			"client not found")
		return
	}
	msg, err := BuildInfoJSON(info)
	if err != nil {
		fmt.Fprintln(os.Stderr, "json.Marshal failed")
		Reply(r.PID, int(protocol.StatusGeneral),
			"json.Marshal failed")
		return
	}
	Reply(r.PID, int(protocol.StatusOK), msg)
}

func handleSubscribe(r protocol.SubscribeReq, s *Server) {
	if !protocol.ValidName(r.Name) {
		fmt.Fprintf(os.Stderr,
			"invalid client name: %q\n", r.Name)
		return
	}
	if !protocol.ValidName(r.Topic) {
		fmt.Fprintf(os.Stderr,
			"invalid topic name: %q\n", r.Topic)
		return
	}
	s.mu.Lock()
	t, exists := s.topics[r.Topic]
	if !exists {
		s.mu.Unlock()
		Reply(r.PID, int(protocol.StatusClient), "topic: not found")
		return
	}
	clientIPC := fmt.Sprintf("%s.%s", s.IPC, r.Name)
	newConsumer := &Consumer{
		name:   r.Name,
		prefix: r.Prefix,
		fifo:   clientIPC,
		notify: make(chan struct{}, 1),
		done:   make(chan struct{}, 1)}
	client := s.clients.Get(r.Name)
	if client == nil {
		client = &ClientMeta{
			Name:      r.Name,
			Topic:     r.Topic,
			Prefix:    r.Prefix,
			IPC:       clientIPC,
			Connected: true,
			LastSeen:  time.Now(),
			Consumer:  newConsumer}
		if r.HassOffset {
			client.Offset = r.Offset
		}
		s.clients.Insert(client)
	} else {
		if client.Connected {
			s.mu.Unlock()
			Reply(r.PID, int(protocol.StatusClient),
				"client already connected")
			return
		}
		offset := client.Offset
		if r.HassOffset {
			offset = r.Offset
		} else if r.Topic != client.Topic {
			offset = 0
		}
		client.Prefix = r.Prefix
		client.Topic = r.Topic
		client.Offset = offset
		client.Connected = true
		client.LastSeen = time.Now()
		client.Consumer = newConsumer
	}
	topicName := client.Topic
	s.mu.Unlock()
	t.requests <- subscribeMsg{
		SubscribeReq: r, client: client, consumer: newConsumer}
	Reply(r.PID, int(protocol.StatusOK),
		fmt.Sprintf("subscribed to %s", topicName))
}

func handleCommit(r protocol.CommitReq, s *Server) {
	s.mu.Lock()
	client := s.clients.Get(r.Client)
	if client == nil {
		s.mu.Unlock()
		fmt.Fprintln(os.Stderr, "client not found")
		return
	}
	t := s.topics[client.Topic]
	consumer := client.Consumer
	s.mu.Unlock()
	if t == nil {
		fmt.Fprintln(os.Stderr, "topic not found")
		return
	}

	t.mu.RLock()
	storageLength := uint32(len(t.storage))
	t.mu.RUnlock()

	s.mu.Lock()
	if r.Offset > client.Offset {
		client.Offset = r.Offset
	}
	offset := client.Offset
	client.LastSeen = time.Now()
	s.mu.Unlock()

	if offset < storageLength {
		select {
		case consumer.notify <- struct{}{}:
		default:
		}
	}
}
