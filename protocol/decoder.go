package protocol

import (
	"encoding/binary"
	"fmt"
)

func decodeProduce(body []byte, pid uint32) (ProduceReq, error) {
	r := Reader{Body: body}
	topic := r.ReadString()
	key := r.ReadString()
	value := r.ReadString()
	if r.Err != nil {
		return ProduceReq{}, r.Err
	}
	return ProduceReq{
		Topic: topic,
		Key:   key,
		Value: value,
		Base:  Base{PID: pid},
	}, nil
}

func decodeCommit(body []byte, pid uint32) (CommitReq, error) {
	r := Reader{Body: body}
	offset := r.ReadUint32()
	name := r.ReadString()
	if r.Err != nil {
		return CommitReq{}, r.Err
	}
	return CommitReq{
		Client: name,
		Offset: offset,
		Base:   Base{PID: pid}}, nil
}

func decodeSubscribe(body []byte, pid uint32) (SubscribeReq, error) {
	r := Reader{Body: body}
	flag := r.readByte() == 1
	offset := r.ReadUint32()
	topic := r.ReadString()
	name := r.ReadString()
	prefix := r.ReadString()
	if r.Err != nil {
		return SubscribeReq{}, r.Err
	}
	return SubscribeReq{
		Topic:      topic,
		Name:       name,
		Prefix:     prefix,
		Offset:     offset,
		HassOffset: flag,
		Base:       Base{PID: pid},
	}, nil
}

func Decode(header, body []byte) (Request, error) {
	h := header[0]
	pid := binary.LittleEndian.Uint32(header[1:5])
	switch h {
	case TypeCommit:
		return decodeCommit(body, pid)
	case TypeProduce:
		return decodeProduce(body, pid)
	case TypeSubscribe:
		return decodeSubscribe(body, pid)
	case TypeInfo:
		return InfoReq{
			Client: string(body),
			Base:   Base{PID: pid}}, nil
	case TypeCreate:
		return CreateReq{
			Topic: string(body),
			Base:  Base{PID: pid}}, nil
	case TypeList:
		return ListReq{
			Base: Base{PID: pid}}, nil
	case TypeHeartbeat:
		return HeartbeatReq{
			Client: string(body),
			Base:   Base{PID: pid}}, nil
	case TypeDisconnect:
		return DisconnectReq{
			Client: string(body),
			Base:   Base{PID: pid}}, nil
	case TypeCheck:
		return CheckReq{Topic: string(body),
			Base: Base{PID: pid}}, nil
	}
	return nil, fmt.Errorf("unknown request type: %d", h)
}
