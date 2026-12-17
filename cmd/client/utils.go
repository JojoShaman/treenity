package main

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
	"treenity/protocol"
)

type Msg struct {
	Key   string
	Value string
	Error error
}

type Payload struct {
	Offset  uint32
	Message string
}

func heartbeat(fifo string, pid uint32, name string, stop <-chan struct{}) {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			if b, err := protocol.DisconnectEncode(
				protocol.TypeHeartbeat, pid, name); err == nil {
				SendRequest(fifo, b)
			}
		case <-stop:
			return
		}
	}
}

func processInput(text string) Msg {
	before, after, sep := strings.Cut(text, ":")
	if !sep {
		return Msg{Key: "", Value: "", Error: &protocol.ExitError{
			Code: int(protocol.StatusGeneral),
			Msg:  "\nwrong input format, exptected: key:value"}}
	}
	if len(before)+len(after) > protocol.MaxMessageSize {
		return Msg{Key: "", Value: "", Error: &protocol.ExitError{
			Code: int(protocol.StatusGeneral),
			Msg:  "\nmessage size too big"}}
	}
	return Msg{Key: before, Value: after, Error: nil}
}

func textMode(ch chan Msg) {
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		if m := processInput(scanner.Text()); m.Error != nil {
			ch <- m
			return
		} else {
			ch <- m
		}
	}
	if err := scanner.Err(); err != nil {
		ch <- Msg{Key: "", Value: "", Error: &protocol.ExitError{
			Code: int(protocol.StatusGeneral),
			Msg:  err.Error()}}
	}
	close(ch)
}

func rawMode(ch chan Msg) {
	defer close(ch)
	in := bufio.NewReader(os.Stdin)

	for {
		var size [4]byte
		if _, err := io.ReadFull(in, size[:]); err != nil {
			if err == io.EOF {
				return
			} else {
				ch <- Msg{Key: "", Value: "",
					Error: errors.New("partial record at EOF")}
				return
			}
		}
		keyLen := binary.LittleEndian.Uint32(size[:])
		if keyLen > protocol.MaxMessageSize {
			ch <- Msg{Key: "", Value: "",
				Error: errors.New("size too big")}
			return
		}
		key := make([]byte, keyLen)
		if _, err := io.ReadFull(in, key); err != nil {
			ch <- Msg{Key: "", Value: "",
				Error: errors.New("partial record at EOF")}
			return
		}
		if _, err := io.ReadFull(in, size[:]); err != nil {
			ch <- Msg{Key: "", Value: "",
				Error: errors.New("partial record at EOF")}
			return
		}
		valLen := binary.LittleEndian.Uint32(size[:])
		if valLen > protocol.MaxMessageSize-keyLen {
			ch <- Msg{Key: "", Value: "",
				Error: errors.New("message too long")}
			return
		}
		value := make([]byte, valLen)
		if _, err := io.ReadFull(in, value); err != nil {
			ch <- Msg{Key: "", Value: "",
				Error: errors.New("partial record at EOF")}
			return
		}
		ch <- Msg{Key: string(key), Value: string(value), Error: nil}
	}
}

func scanner(ch chan Msg, raw bool) {
	if raw == true {
		rawMode(ch)
	} else {
		textMode(ch)
	}
}

func Produce(fifo string, pid uint32, topic string, raw bool) error {
	if topic == "" {
		return &protocol.ExitError{
			Code: int(protocol.StatusGeneral),
			Msg:  "no topic was given"}
	}
	produceCh := make(chan Msg, 1)
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go scanner(produceCh, raw)
	for {
		select {
		case publish, ok := <-produceCh:
			if !ok {
				return nil
			}
			if publish.Error != nil {
				return &protocol.ExitError{
					Code: int(protocol.StatusGeneral),
					Msg:  publish.Error.Error()}
			}
			if message, err := protocol.ProduceEncode(
				protocol.TypeProduce,
				pid, topic,
				publish.Key,
				publish.Value); err != nil {
				return &protocol.ExitError{
					Code: int(protocol.StatusGeneral),
					Msg:  err.Error()}
			} else {
				if err := SendRequest(fifo, message); err != nil {
					return err
				}
			}

		case <-sigCh:
			return &protocol.ExitError{
				Code: int(protocol.StatusOK),
				Msg:  "\ninterrupted"}
		}
	}
}

func WaitReply(r io.Reader, show bool) error {
	repCh := make(chan protocol.Response, 1)
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go waitResponse(r, repCh)

	select {
	case <-time.After(3 * time.Second):
		return &protocol.ExitError{
			Code: int(protocol.StatusIPC),
			Msg:  "\nserver not responding"}
	case rep, ok := <-repCh:
		if !ok {
			return &protocol.ExitError{
				Code: int(protocol.StatusIPC),
				Msg:  "\nserver not responding"}
		}
		if rep.Status != protocol.StatusOK {
			return &protocol.ExitError{
				Code: int(rep.Status),
				Msg:  string(rep.Payload)}
		}
		if show {
			fmt.Print(string(rep.Payload))
		}
		return nil
	case <-sigCh:
		return &protocol.ExitError{
			Code: int(protocol.StatusOK),
			Msg:  "\ninterrupted"}
	}
}

func MakeFifo(path string) (func(), error) {
	os.Remove(path)
	if err := syscall.Mkfifo(path, 0666); err != nil {
		return nil, &protocol.ExitError{
			Code: int(protocol.StatusGeneral),
			Msg:  err.Error()}
	}
	return func() { os.Remove(path) }, nil
}

func OpenReplyFifo(path string, flag int) (*os.File, func(), error) {
	f, err := os.OpenFile(path, flag, 0)
	if err != nil {
		os.Remove(path)
		return nil, nil, &protocol.ExitError{
			Code: int(protocol.StatusGeneral),
			Msg:  err.Error()}
	}
	return f, func() { f.Close() }, nil
}

func SendRequest(ipc string, req []byte) error {
	f, err := os.OpenFile(ipc, os.O_WRONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		code := protocol.StatusGeneral
		if errors.Is(err, syscall.ENXIO) {
			code = protocol.StatusIPC
		}
		return &protocol.ExitError{
			Code: int(code),
			Msg:  err.Error()}
	}
	defer f.Close()
	_, err = f.Write(req)
	if err != nil {
		return &protocol.ExitError{
			Code: int(protocol.StatusIPC),
			Msg:  err.Error()}
	}
	return err
}

func waitResponse(r io.Reader, ch chan protocol.Response) {
	defer close(ch)
	for {
		rep, err := protocol.ReadResponse(r)
		if err != nil {
			return
		}
		ch <- rep
	}
}

func decodeMessage(payload []byte) (Payload, error) {
	r := protocol.Reader{Body: payload}
	offset := r.ReadUint32()
	key := r.ReadString()
	value := r.ReadString()
	if r.Err != nil {
		return Payload{}, &protocol.ExitError{
			Code: int(protocol.StatusGeneral),
			Msg:  r.Err.Error()}
	}
	return Payload{
		Offset:  offset,
		Message: strings.Join([]string{key, value}, ":")}, nil
}

func disconnect(fifo string, pid uint32, client string) error {
	sentinel, err := protocol.DisconnectEncode(
		protocol.TypeDisconnect, pid, client)
	if err != nil {
		return &protocol.ExitError{
			Code: int(protocol.StatusGeneral),
			Msg:  err.Error()}
	}
	if err := SendRequest(fifo, sentinel); err != nil {
		return err
	}
	return &protocol.ExitError{
		Code: int(protocol.StatusOK),
		Msg:  "\ninterrupted"}
}

func Consume(r io.Reader, fifo string, pid uint32, client string, raw bool) error {
	msgCh := make(chan protocol.Response, 16)
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go waitResponse(r, msgCh)
	stop := make(chan struct{})
	defer close(stop)
	go heartbeat(fifo, pid, client, stop)
	for {
		select {
		case msg, ok := <-msgCh:
			if !ok {
				return &protocol.ExitError{
					Code: int(protocol.StatusIPC),
					Msg:  "\nserver not responding"}
			}
			if msg.Status == protocol.StatusShutdown {
				return nil
			}
			decoded, err := decodeMessage(msg.Payload)
			if err != nil {
				return err
			}
			if raw == true {
				os.Stdout.Write(msg.Payload)
			} else {
				fmt.Println(string(decoded.Message))
			}
			if commit, err := protocol.CommitEncode(
				protocol.TypeCommit, pid, client, decoded.Offset+1); err != nil {
				return &protocol.ExitError{
					Code: int(protocol.StatusGeneral),
					Msg:  err.Error()}
			} else {
				SendRequest(fifo, commit)
			}
		case <-sigCh:
			return disconnect(fifo, pid, client)
		}
	}
}
