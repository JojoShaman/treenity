package protocol

import (
	"encoding/binary"
	"fmt"
	"strconv"
)

func produceArgs(args []string) (bool, error) {
	if len(args) < 4 {
		return false, fmt.Errorf(
			"missing arguments for produce;\n%s", Usage)
	}
	if !ValidName(args[3]) {
		return false, fmt.Errorf(
			"invalid topic name: %q", args[3])
	}
	raw := false
	for _, a := range args[4:] {
		if a != "--raw" {
			return false, fmt.Errorf("unknown option %s;\n%s", a, Usage)
		}
		raw = true
	}
	return raw, nil
}

func createEncode(rType byte, pid uint32, body string) []byte {
	buff := make([]byte, 9+len(body))
	buff[0] = rType
	binary.LittleEndian.PutUint32(buff[1:5], pid)
	binary.LittleEndian.PutUint32(buff[5:9], uint32(len(body)))
	copy(buff[9:], []byte(body))
	return buff
}

func listEncode(rType byte, pid uint32) []byte {
	buff := make([]byte, 9)
	buff[0] = rType
	binary.LittleEndian.PutUint32(buff[1:5], pid)
	binary.LittleEndian.PutUint32(buff[5:9], uint32(0))
	return buff
}

func infoEncode(rType byte, pid uint32, args []string) ([]byte, error) {
	if len(args) < 4 {
		return nil, fmt.Errorf(
			"missing arguments for info;\n%s", Usage)
	}
	subName := args[3]
	if !ValidName(subName) {
		return nil, fmt.Errorf(
			"invalid client name: %q", subName)
	}
	buff := make([]byte, 9+len(subName))
	buff[0] = rType
	binary.LittleEndian.PutUint32(buff[1:5], pid)
	binary.LittleEndian.PutUint32(buff[5:9], uint32(len(subName)))
	copy(buff[9:], []byte(subName))
	return buff, nil
}

func CommitEncode(rType byte, pid uint32, clientName string, offset uint32) ([]byte, error) {
	bodyLen := 4*2 + len(clientName)
	buff := make([]byte, 9+bodyLen)
	buff[0] = rType
	binary.LittleEndian.PutUint32(buff[1:5], pid)
	binary.LittleEndian.PutUint32(buff[5:9], uint32(bodyLen))
	binary.LittleEndian.PutUint32(buff[9:13], offset)
	binary.LittleEndian.PutUint32(buff[13:17], uint32(len(clientName)))
	copy(buff[17:], []byte(clientName))
	return buff, nil
}

func DisconnectEncode(rType byte, pid uint32, clientName string) ([]byte, error) {
	buff := make([]byte, 9+len(clientName))
	buff[0] = rType
	binary.LittleEndian.PutUint32(buff[1:5], pid)
	binary.LittleEndian.PutUint32(buff[5:9], uint32(len(clientName)))
	copy(buff[9:], []byte(clientName))
	return buff, nil
}

func subscribeEncode(
	rType byte, pid uint32, args []string) ([]byte, bool, error) {
	if len(args) < 5 {
		return nil, false, fmt.Errorf(
			"missing arguments for subscribe;\n%s", Usage)
	}
	topic, name := args[3], args[4]
	if !ValidName(topic) {
		return nil, false, fmt.Errorf(
			"invalid topic name: %q", topic)
	}
	if !ValidName(name) {
		return nil, false, fmt.Errorf(
			"invalid client name: %q", name)
	}
	var prefix string
	var offset uint32
	var hasOffset, raw bool

	for i := 5; i < len(args); i++ {
		switch args[i] {
		case "--raw":
			raw = true
		case "--prefix":
			i++
			if i >= len(args) {
				return nil, false, fmt.Errorf(
					"--prefix needs a value;\n%s", Usage)
			}
			prefix = args[i]
		case "--offset":
			i++
			if i >= len(args) {
				return nil, false, fmt.Errorf(
					"--offset needs a value;\n%s", Usage)
			}
			n, err := strconv.ParseUint(args[i], 10, 32)
			if err != nil {
				return nil, false, fmt.Errorf(
					"invalid offset: %s", args[i])
			}
			offset = uint32(n)
			hasOffset = true
		default:
			return nil, false, fmt.Errorf(
				"unknown option %s;\n%s", args[i], Usage)
		}
	}

	bodyLen := 1 + 4 + 3*4 + len(topic) + len(name) + len(prefix)
	buff := make([]byte, 9+bodyLen)
	buff[0] = rType
	binary.LittleEndian.PutUint32(buff[1:5], pid)
	binary.LittleEndian.PutUint32(buff[5:9], uint32(bodyLen))

	pos := 9
	if hasOffset {
		buff[pos] = 1
	}
	pos++
	binary.LittleEndian.PutUint32(buff[pos:], offset)
	pos += 4
	for _, s := range []string{topic, name, prefix} {
		binary.LittleEndian.PutUint32(buff[pos:], uint32(len(s)))
		pos += 4
		pos += copy(buff[pos:], s)
	}
	return buff, raw, nil
}

func ProduceEncode(
	rType byte, pid uint32, topic, key, value string) ([]byte, error) {
	bodyLen := 3*4 + len(topic) + len(key) + len(value)
	buff := make([]byte, 9+bodyLen)
	buff[0] = rType
	binary.LittleEndian.PutUint32(buff[1:5], pid)
	binary.LittleEndian.PutUint32(buff[5:9], uint32(bodyLen))

	pos := 9
	for _, s := range []string{topic, key, value} {
		binary.LittleEndian.PutUint32(buff[pos:], uint32(len(s)))
		pos += 4
		pos += copy(buff[pos:], s)
	}
	return buff, nil
}

type Encoded struct {
	Req []byte
	Err error
	Raw bool
}

func Encode(args []string, pid uint32) Encoded {
	req := args[2]
	switch req {
	case "create":
		if len(args) != 4 {
			return Encoded{
				Req: nil,
				Err: fmt.Errorf(
					"missing arguments for create;\n%s", Usage),
				Raw: false}
		}
		if !ValidName(args[3]) {
			return Encoded{Err: fmt.Errorf(
				"invalid topic name: %q", args[3])}
		}
		return Encoded{Req: createEncode(
			TypeCreate, pid, args[3]), Err: nil, Raw: false}
	case "list":
		return Encoded{Req: listEncode(
			TypeList, pid), Err: nil, Raw: false}
	case "info":
		r, err := infoEncode(TypeInfo, pid, args)
		return Encoded{Req: r, Err: err, Raw: false}
	case "subscribe":
		r, raw, err := subscribeEncode(
			TypeSubscribe, pid, args)
		return Encoded{Req: r, Err: err, Raw: raw}
	case "produce":
		raw, err := produceArgs(args)
		if err != nil {
			return Encoded{Err: err}
		}
		return Encoded{Req: createEncode(TypeCheck, pid, args[3]),
			Raw: raw}
	}
	return Encoded{
		Req: []byte{}, Err: fmt.Errorf("invalid request"),
		Raw: false}
}
