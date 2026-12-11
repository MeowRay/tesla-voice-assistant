package protocol

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

const (
	// TagJSON matches Tesla car-assist MakeJsonMessage (byte 0 = 0x02).
	TagJSON        byte = 0x02
	MaxPayloadSize      = 0xFFFFFF // 16MB - 1, verified from MakeJsonMessage
)

// WriteJSON encodes msg using Tesla car-assist's 4-byte framing:
// [tag=0x02 (1 byte)][payload length uint24 little-endian (3 bytes)][JSON payload].
func WriteJSON(w io.Writer, msg any) error {
	payload, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("marshal json: %w", err)
	}
	if len(payload) > MaxPayloadSize {
		return errors.New("payload limited to 16MB")
	}
	var hdr [4]byte
	hdr[0] = TagJSON
	hdr[1] = byte(len(payload))
	hdr[2] = byte(len(payload) >> 8)
	hdr[3] = byte(len(payload) >> 16)
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err = w.Write(payload)
	return err
}

// ReadFrame reads a single 4-byte-framed message matching car-assist readControlMessage.
func ReadFrame(r io.Reader) (byte, []byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	tag := hdr[0]
	n := int(hdr[1]) | int(hdr[2])<<8 | int(hdr[3])<<16
	if n < 0 || n > MaxPayloadSize {
		return tag, nil, fmt.Errorf("invalid payload size: %d", n)
	}
	payload := make([]byte, n)
	if _, err := io.ReadFull(r, payload); err != nil {
		return tag, nil, err
	}
	return tag, payload, nil
}

// ReadJSON reads a framed JSON control message into a map.
func ReadJSON(r io.Reader) (map[string]any, []byte, error) {
	tag, payload, err := ReadFrame(r)
	if err != nil {
		return nil, nil, err
	}
	if tag != TagJSON {
		return nil, payload, fmt.Errorf("unexpected tag: 0x%02x", tag)
	}
	var out map[string]any
	if err := json.Unmarshal(payload, &out); err != nil {
		return nil, payload, fmt.Errorf("unmarshal json: %w", err)
	}
	return out, payload, nil
}
