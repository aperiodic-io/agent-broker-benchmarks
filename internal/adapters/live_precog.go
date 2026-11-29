package adapters

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"slices"
	"time"

	"github.com/aperiodic-io/agent-broker-benchmarks/internal/bench"
	"github.com/aperiodic-io/agent-broker-benchmarks/internal/workload"
)

const (
	precogHello           = 1
	precogAck             = 4
	precogControlResponse = 6
	precogError           = 7
	precogPush            = 10
	precogSubscribeMany   = 12
)

func precogFollowers(nodes []string, token string) bench.OpenFollower {
	return func(ctx context.Context, cfg bench.Config, copy int, receive bench.Delivery) (func() error, error) {
		const chunk = 1024
		var conns []net.Conn
		closeAll := func() {
			for _, conn := range conns {
				_ = conn.Close()
			}
		}
		var tasks []func(context.Context) error
		// Each copy is read from a different replica, with independent cursors.
		for first := 0; first < cfg.Streams; first += chunk {
			names := make([]string, min(chunk, cfg.Streams-first))
			for i := range names {
				names[i] = workload.Name(cfg.Namespace, uint32(first+i))
			}
			conn, err := (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, "tcp", nodes[copy])
			if err != nil {
				closeAll()
				return nil, err
			}
			conns = append(conns, conn)
			in := bufio.NewReaderSize(conn, 64<<10)
			stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
			err = openPrecogFeed(conn, in, token, names)
			stop()
			if err != nil {
				closeAll()
				return nil, err
			}
			tasks = append(tasks, func(ctx context.Context) error {
				stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
				defer stop()
				buf := make([]byte, 0, 4096)
				for {
					kind, req, body, err := readPrecogFrame(in, buf)
					if err != nil {
						return err
					}
					buf = body[:0]
					if kind != precogPush || req != 2 {
						return fmt.Errorf("unexpected Precog push frame %d/%d", kind, req)
					}
					name, payload, err := precogLivePayload(body)
					if err != nil {
						return err
					}
					if err := receive(name, payload); err != nil {
						return err
					}
				}
			})
		}
		return func() error {
			defer closeAll()
			return parallelFeeds(ctx, tasks)()
		}, nil
	}
}

func openPrecogFeed(conn net.Conn, input io.Reader, token string, names []string) error {
	if err := conn.SetDeadline(time.Now().Add(30 * time.Second)); err != nil {
		return err
	}
	if err := writePrecogFrame(conn, precogHello, 1, map[string]string{"token": token}); err != nil {
		return err
	}
	kind, req, body, err := readPrecogFrame(input, nil)
	if err != nil {
		return err
	}
	if kind != precogAck || req != 1 {
		return fmt.Errorf("Precog failed live Hello: frame %d/%d", kind, req)
	}
	if err := writePrecogFrame(conn, precogSubscribeMany, 2, map[string][]string{"add": names}); err != nil {
		return err
	}
	kind, req, body, err = readPrecogFrame(input, body[:0])
	if err != nil {
		return err
	}
	if kind == precogError {
		return fmt.Errorf("Precog feed refused: %s", body)
	}
	var reply struct {
		Added   []string    `json:"added"`
		Refused [][2]string `json:"refused"`
	}
	if kind != precogControlResponse || req != 2 || json.Unmarshal(body, &reply) != nil ||
		len(reply.Refused) != 0 || !slices.Equal(names, reply.Added) {
		return fmt.Errorf("Precog subscribed %d/%d streams, refused %d (frame %d/%d)",
			len(reply.Added), len(names), len(reply.Refused), kind, req)
	}
	return conn.SetDeadline(time.Time{})
}

func writePrecogFrame(w io.Writer, kind byte, req uint64, value any) error {
	body, err := json.Marshal(value)
	if err != nil {
		return err
	}
	var header [13]byte
	binary.LittleEndian.PutUint32(header[:], uint32(9+len(body)))
	header[4] = kind
	binary.LittleEndian.PutUint64(header[5:], req)
	_, err = w.Write(append(header[:], body...))
	return err
}

func readPrecogFrame(r io.Reader, buf []byte) (byte, uint64, []byte, error) {
	var header [13]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return 0, 0, nil, err
	}
	n := binary.LittleEndian.Uint32(header[:])
	if n < 9 || n > 16<<20 {
		return 0, 0, nil, errors.New("invalid Precog frame length")
	}
	buf = slices.Grow(buf[:0], int(n)-9)[:int(n)-9]
	_, err := io.ReadFull(r, buf)
	return header[4], binary.LittleEndian.Uint64(header[5:]), buf, err
}

var feedCRC = crc32.MakeTable(crc32.Castagnoli)

// The workload sends exactly one uncompressed, keyless PCB2 event per append.
func precogLivePayload(batch []byte) (string, []byte, error) {
	const eventHeader = 8 + 2 + 4
	invalid := errors.New("unexpected Precog live batch")
	if len(batch) < 4+2+2+8+8+4+4+eventHeader+4 || string(batch[:4]) != "PCB2" {
		return "", nil, invalid
	}
	body := batch[:len(batch)-4]
	if crc32.Checksum(body, feedCRC) != binary.LittleEndian.Uint32(batch[len(body):]) {
		return "", nil, errors.New("Precog live batch CRC mismatch")
	}
	readName := func(at int) (string, int) {
		if at > len(body)-2 {
			return "", len(body)
		}
		n := int(binary.LittleEndian.Uint16(body[at:]))
		if n == 0 || n > len(body)-at-2 {
			return "", len(body)
		}
		return string(body[at+2 : at+2+n]), at + 2 + n
	}
	name, at := readName(4)
	writer, at := readName(at)
	if name == "" || writer != "agent" || len(body)-at < 24+eventHeader {
		return "", nil, invalid
	}
	if binary.LittleEndian.Uint32(body[at+16:]) != 1 {
		return "", nil, invalid
	}
	event := body[at+24:]
	if binary.LittleEndian.Uint16(event[8:]) != 0 ||
		int(binary.LittleEndian.Uint32(event[10:])) != len(event)-eventHeader {
		return "", nil, invalid
	}
	return name, event[eventHeader:], nil
}
