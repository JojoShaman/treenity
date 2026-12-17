package main

import "testing"

func TestInfo(t *testing.T) {
	info := ClientInfo{
		Client: "client0",
		Topic:  "user_events",
		Offset: 4,
		Prefix: "user.create",
		IPC:    "/tmp/treenity.server.2645758.client0",
	}
	want := `{"client":"client0","topic":"user_events","offset":4,` +
		`"prefix":"user.create","ipc":"/tmp/treenity.server.2645758.client0"}`

	got, err := BuildInfoJSON(info)
	if err != nil {
		t.Fatalf("BuildInfoJSON failed: %v", err)
	}
	if got != want {
		t.Errorf("\ngot  %s\nwant %s", got, want)
	}
}

func TestInfoEmptyPrefix(t *testing.T) {
	info := ClientInfo{Client: "c", Topic: "t", Offset: 0,
		Prefix: "", IPC: "/tmp/x.c"}
	want := `{"client":"c","topic":"t","offset":0,"prefix":"","ipc":"/tmp/x.c"}`
	got, err := BuildInfoJSON(info)
	if err != nil || got != want {
		t.Errorf("got %q (err %v), want %q", got, err, want)
	}
}
