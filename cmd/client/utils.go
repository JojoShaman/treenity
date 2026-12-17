package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"
	"treenity/protocol"
)

type Msg struct {
	Key   string
	Value string
	Error error
}

func WaitReply(r io.Reader) error {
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
		fmt.Print(string(rep.Payload))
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
