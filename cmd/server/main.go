package main

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
	"treenity/protocol"
)

func main() {
	err := run()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Exit(0)
}

const ServerFifoPath = "/tmp/treenity.server."
const ReplyFifoPath = "/tmp/treenity.reply."

type Server struct {
	topics  map[string]*Topic
	t_list  []string
	clients *Hashtable
	IPC     string
	mu      sync.RWMutex
	quit    chan struct{}
	wg      sync.WaitGroup
}

type Message struct {
	key   string
	value string
}

type Consumer struct {
	name   string
	prefix string
	fifo   string
	notify chan struct{}
	done   chan struct{}
}

type ClientInfo struct {
	Client string `json:"client"`
	Topic  string `json:"topic"`
	Offset uint32 `json:"offset"`
	Prefix string `json:"prefix"`
	IPC    string `json:"ipc"`
}

type deadClient struct {
	consumer *Consumer
	client   *ClientMeta
	topic    *Topic
}

func watchClients(s *Server) {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			var dead []deadClient
			s.mu.RLock()
			s.clients.Each(func(c *ClientMeta) {
				if c.Connected && time.Since(c.LastSeen) > 3*time.Second {
					dead = append(dead,
						deadClient{c.Consumer, c, s.topics[c.Topic]})
				}
			})
			s.mu.RUnlock()
			for _, d := range dead {
				if d.topic != nil {
					dropClient(d.consumer, d.client, d.topic, s)
				}
			}
		case <-s.quit:
			return
		}
	}
}

func Reply(pid uint32, status int, message string) error {
	clientPath := fmt.Sprintf("%s%d", ReplyFifoPath, pid)
	f, err := os.OpenFile(clientPath, os.O_WRONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	message += "\n"
	buff := make([]byte, 5+len(message))
	buff[0] = byte(status)
	binary.LittleEndian.PutUint32(buff[1:5], uint32(len(message)))
	copy(buff[5:], []byte(message))
	f.Write(buff)
	f.Close()
	return nil
}

func waitRequest(ch chan protocol.Request, f io.Reader) {
	for {
		req, err := protocol.ReadRequest(f)
		if err != nil {
			fmt.Fprintln(os.Stderr, err.Error())
			continue
		}
		ch <- req
	}
}

func run() error {
	server := Server{
		topics:  make(map[string]*Topic),
		clients: NewHashtable(),
		quit:    make(chan struct{})}
	server.IPC = fmt.Sprintf(
		"%s%d", ServerFifoPath, uint32(os.Getpid()))
	os.Remove(server.IPC)
	defer os.Remove(server.IPC)
	err := syscall.Mkfifo(server.IPC, 0666)
	if err != nil {
		return err
	}
	fmt.Println(server.IPC)
	reqCh := make(chan protocol.Request, 1)
	if f, err := os.OpenFile(server.IPC, os.O_RDWR, 0); err != nil {
		return err
	} else {
		defer f.Close()
		go waitRequest(reqCh, f)
	}
	go watchClients(&server)
	return listen(reqCh, &server)
}

func shutdown(ch chan protocol.Request, s *Server) {
	close(s.quit)
	done := make(chan struct{})
	go func() { s.wg.Wait(); close(done) }()
	timeout := time.After(5 * time.Second)
loop:
	for {
		select {
		case req := <-ch:
			if r, ok := req.(protocol.CommitReq); ok {
				handleCommit(r, s)
			}
		case <-done:
			break loop
		case <-timeout:
			break loop
		}
	}
	s.mu.RLock()
	s.clients.Each(func(c *ClientMeta) { os.Remove(c.IPC) })
	s.mu.RUnlock()
}

func listen(ch chan protocol.Request, s *Server) error {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	for {
		select {
		case req := <-ch:
			HandleRequest(req, s)
		case <-sigCh:
			shutdown(ch, s)
			return nil
		}
	}
}
