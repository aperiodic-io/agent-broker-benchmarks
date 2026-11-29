package adapters

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"testing"
)

func TestPrecogLivePayloadChecksShapeAndCRC(t *testing.T) {
	payload := []byte("agent event")
	batch := []byte("PCB2")
	for _, name := range []string{"agent.test.0", "agent"} {
		batch = binary.LittleEndian.AppendUint16(batch, uint16(len(name)))
		batch = append(batch, name...)
	}
	batch = binary.LittleEndian.AppendUint64(batch, 0) // epoch
	batch = binary.LittleEndian.AppendUint64(batch, 0) // first sequence
	batch = binary.LittleEndian.AppendUint32(batch, 1) // event count
	batch = binary.LittleEndian.AppendUint32(batch, 0) // batch identity
	batch = binary.LittleEndian.AppendUint64(batch, 0) // event time
	batch = binary.LittleEndian.AppendUint16(batch, 0) // key length
	batch = binary.LittleEndian.AppendUint32(batch, uint32(len(payload)))
	batch = append(batch, payload...)
	batch = binary.LittleEndian.AppendUint32(batch, crc32.Checksum(batch, feedCRC))
	name, got, err := precogLivePayload(batch)
	if err != nil || name != "agent.test.0" || !bytes.Equal(got, payload) {
		t.Fatalf("got %q %q %v", name, got, err)
	}
	for i := range batch {
		if _, _, err := precogLivePayload(batch[:i]); err == nil {
			t.Fatalf("accepted batch truncated at %d bytes", i)
		}
	}
	batch[len(batch)-5] ^= 1
	if _, _, err := precogLivePayload(batch); err == nil {
		t.Fatal("accepted changed payload")
	}
}
