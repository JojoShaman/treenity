package main

import (
	"encoding/json"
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
	case protocol.InfoReq:
		handleInfo(r, s)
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
