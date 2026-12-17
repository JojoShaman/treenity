package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const (
	MaxMessageSize = 1024
	MaxNameSize    = 32
	HeaderSize     = 9

	MaxBodySize = 1 + 4 + 3*4 + 2*MaxNameSize + MaxMessageSize
)

type Reader struct {
	Body []byte
	Pos  int
	Err  error
}

func (r *Reader) readByte() byte {
	if r.Err != nil {
		return 0
	}
	if r.Pos+1 > len(r.Body) {
		r.Err = errors.New("buffer too short")
		return 0
	}
	v := r.Body[r.Pos]
	r.Pos++
	return v
}

func (r *Reader) ReadUint32() uint32 {
	if r.Err != nil {
		return 0
	}
	if r.Pos+4 > len(r.Body) {
		r.Err = errors.New("buffer too short")
		return 0
	}
	v := binary.LittleEndian.Uint32(r.Body[r.Pos : r.Pos+4])
	r.Pos += 4
	return v
}

func (r *Reader) ReadString() string {
	n := r.ReadUint32()
	if r.Err != nil {
		return ""
	}
	if r.Pos+int(n) > len(r.Body) {
		r.Err = errors.New("buffer too short")
		return ""
	}
	v := string(r.Body[r.Pos : r.Pos+int(n)])
	r.Pos += int(n)
	return v
}

func ReadRequest(r io.Reader) (Request, error) {
	header := make([]byte, HeaderSize)
	_, err := io.ReadFull(r, header)
	if err != nil {
		return nil, err
	}
	length := binary.LittleEndian.Uint32(header[5:9])
	if length > MaxBodySize {
		io.CopyN(io.Discard, r, int64(length))
		return nil, fmt.Errorf(
			"length of the request cannot exceed %d bytes", MaxBodySize)
	}
	body := make([]byte, length)
	_, err = io.ReadFull(r, body)
	if err != nil {
		return nil, err
	}
	return Decode(header, body)
}

func ReadResponse(r io.Reader) (Response, error) {
	header := make([]byte, 5)
	if _, err := io.ReadFull(r, header); err != nil {
		return Response{}, err
	}
	msg_len := binary.LittleEndian.Uint32(header[1:5])
	message := make([]byte, msg_len)
	if _, err := io.ReadFull(r, message); err != nil {
		return Response{}, err
	}
	return Response{Status: header[0], Payload: message}, nil
}

func ValidName(s string) bool {
	if len(s) < 1 || len(s) > MaxNameSize {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		ok := (c >= 'a' && c <= 'z') ||
			(c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') ||
			c == '_' || c == '.' || c == '-'
		if !ok {
			return false
		}
	}
	return true
}
