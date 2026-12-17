package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"syscall"
	"time"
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

type subscribeMsg struct {
	protocol.SubscribeReq
	client   *ClientMeta
	consumer *Consumer
}

type disconnectMsg struct {
	protocol.DisconnectReq
	consumer *Consumer
}

func wake(c *Consumer) {
	select {
	case c.notify <- struct{}{}:
	default:
	}
}

func (t *Topic) run(s *Server) {
	for req := range t.requests {
		switch r := req.(type) {
		case protocol.ProduceReq:
			t.mu.Lock()
			t.storage = append(t.storage,
				Message{key: r.Key, value: r.Value})
			t.mu.Unlock()
			for _, c := range t.filter.Match(r.Key) {
				wake(c)
			}
		case subscribeMsg:
			t.filter.Insert(r.consumer.prefix, r.consumer)
			s.wg.Add(1)
			go func() {
				if err := deliver(r.consumer, r.client, t, s); err != nil {
					fmt.Fprintln(os.Stderr, err.Error())
				}
			}()
			wake(r.consumer)
		case disconnectMsg:
			t.filter.Remove(r.consumer.prefix, r.consumer)
			select {
			case r.consumer.done <- struct{}{}:
			default:
			}
		}
	}
}

func dropClient(c *Consumer, client *ClientMeta, t *Topic, s *Server) {
	s.mu.Lock()
	mine := client.Consumer == c && client.Connected
	if mine {
		client.Connected = false
	}
	s.mu.Unlock()
	if !mine {
		return
	}
	t.requests <- disconnectMsg{consumer: c}
	os.Remove(c.fifo)
}

func (t *Topic) nextMatch(from int, prefix string) (Message, int, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	for i := from; i < len(t.storage); i++ {
		if strings.HasPrefix(t.storage[i].key, prefix) {
			return t.storage[i], i, true
		}
	}
	return Message{}, 0, false
}

func waitCommit(s *Server, client *ClientMeta, next int) {
	deadline := time.After(5 * time.Second)
	for {
		s.mu.RLock()
		committed := int(client.Offset)
		s.mu.RUnlock()
		if committed >= next {
			return
		}
		select {
		case <-time.After(20 * time.Millisecond):
		case <-deadline:
			return
		}
	}
}

func deliver(c *Consumer, client *ClientMeta, t *Topic, s *Server) error {
	defer s.wg.Done()
	f, err := os.OpenFile(c.fifo, os.O_WRONLY|syscall.O_NONBLOCK, 0666)
	if err != nil {
		dropClient(c, client, t, s)
		return err
	}
	defer f.Close()
	next := 0
	flush := func() error {
		for {
			s.mu.RLock()
			start := int(client.Offset)
			s.mu.RUnlock()
			if next > start {
				start = next
			}
			m, i, found := t.nextMatch(start, c.prefix)
			if !found {
				return nil
			}
			if err := sendMessage(m.key, m.value, f, uint32(i)); err != nil {
				return err
			}
			next = i + 1
		}
	}
	fail := func(err error) error {
		if errors.Is(err, syscall.EPIPE) {
			dropClient(c, client, t, s)
		}
		return fmt.Errorf("%s: connection lost: %w", client.Name, err)
	}
	for {
		select {
		case <-c.notify:
			if err := flush(); err != nil {
				return fail(err)
			}
		case <-c.done:
			return nil
		case <-s.quit:
			if err := flush(); err != nil {
				return fail(err)
			}
			waitCommit(s, client, next)
			sendShutdown(f)
			return nil
		}
	}
}

func sendMessage(key string, value string, f *os.File, offset uint32) error {
	keyLen := len(key)
	valLen := len(value)
	p_len := keyLen + valLen + 4*3
	buff := make([]byte, 5+p_len)
	pos := 0
	buff[pos] = protocol.StatusOK
	pos += 1
	binary.LittleEndian.PutUint32(buff[pos:], uint32(p_len))
	pos += 4
	binary.LittleEndian.PutUint32(buff[pos:], offset)
	pos += 4
	binary.LittleEndian.PutUint32(buff[pos:], uint32(keyLen))
	pos += 4
	copy(buff[pos:], key)
	pos += keyLen
	binary.LittleEndian.PutUint32(buff[pos:], uint32(valLen))
	pos += 4
	copy(buff[pos:], []byte(value))
	_, err := f.Write(buff)
	return err
}

func sendShutdown(f *os.File) {
	buff := make([]byte, 5)
	pos := 0
	buff[pos] = protocol.StatusShutdown
	pos += 1
	binary.LittleEndian.PutUint32(buff[pos:], 0)
	if _, err := f.Write(buff); err != nil {
		fmt.Fprintln(os.Stderr, err.Error())
	}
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
	go t.run(s)
	if err := Reply(request.PID, 0, "topic created"); err != nil {
		return err
	}
	return nil
}
