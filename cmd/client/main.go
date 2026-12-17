package main

import (
	"fmt"
	"os"
	"treenity/protocol"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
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
	if err := SendRequest(args[1], r.Req); err != nil {
		return err
	}
	return WaitReply(reply)
}
