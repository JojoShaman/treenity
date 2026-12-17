package main

import (
	"fmt"
	"os"
	"strings"
	"treenity/protocol"
)

func HandleRequest(
	req protocol.Request, s *Server) {
	switch r := req.(type) {
	case protocol.CreateReq:
		handleCreate(r, s)
	case protocol.ListReq:
		handleList(r, s)
	default:
	}
}

func handleCreate(
	r protocol.CreateReq, s *Server) {
	if err := CreateTopic(r, s); err != nil {
		fmt.Fprintf(os.Stderr,
			"create:%s\n", err)
	}
}

func handleList(r protocol.ListReq, s *Server) {
	s.mu.RLock()
	list := strings.Join(s.t_list, ",")
	s.mu.RUnlock()
	Reply(r.PID, int(protocol.StatusOK), list)
}
