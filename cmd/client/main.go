package main

import (
	"errors"
	"fmt"
	"os"
	"treenity/protocol"
)

type fOpen struct {
	file *os.File
	err  error
}

var ee *protocol.ExitError

func main() {
	err := run()
	if err != nil {
		if errors.As(err, &ee) {
			fmt.Fprintln(os.Stderr, ee.Msg)
			os.Exit(ee.Code)
		} else {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	os.Exit(0)
}

func run() error {
	args := os.Args
	if len(args) <= 2 {
		return &protocol.ExitError{
			Code: int(protocol.StatusGeneral),
			Msg:  protocol.Usage}
	}
	pid := uint32(os.Getpid())
	r := protocol.Encode(args, pid)
	if r.Err != nil {
		return r.Err
	}

	replyPath := fmt.Sprintf("/tmp/treenity.reply.%d", pid)
	rmReply, err := MakeFifo(replyPath)
	if err != nil {
		return err
	}
	defer rmReply()
	reply, closeReply, err := OpenReplyFifo(replyPath, os.O_RDWR)
	if err != nil {
		return err
	}
	defer closeReply()

	var subCh chan fOpen
	if args[2] == "subscribe" {
		subPath := fmt.Sprintf("%s.%s", args[1], args[4])
		rmSub, err := MakeFifo(subPath)
		if err != nil {
			return err
		}
		defer rmSub()
		subCh = make(chan fOpen, 1)
		go func() {
			f, _, err := OpenReplyFifo(subPath, os.O_RDONLY)
			subCh <- fOpen{f, err}

		}()
	}
	if err := SendRequest(args[1], r.Req); err != nil {
		return err
	}
	if err := WaitReply(reply, args[2] != "produce"); err != nil {
		return err
	}
	if args[2] == "produce" {
		return Produce(args[1], pid, args[3], r.Raw)
	}
	if subCh == nil {
		return nil
	}
	sub := <-subCh
	if sub.err != nil {
		return &protocol.ExitError{
			Code: int(protocol.StatusGeneral),
			Msg:  sub.err.Error()}
	}
	defer sub.file.Close()
	return Consume(sub.file, args[1], pid, args[4], r.Raw)
}
