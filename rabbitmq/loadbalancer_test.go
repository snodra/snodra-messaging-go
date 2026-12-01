package rabbitmq

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	snodra "github.com/snodra/snodra-messaging-go"
)

// fakeBalancer is a listener that answers the stream protocol's handshake like a node behind a
// load balancer: connection n advertises nodes[n] (the last one once they run out) in its open
// response.
type fakeBalancer struct {
	listener net.Listener
	nodes    []string
	accepted atomic.Int32
}

func newFakeBalancer(t *testing.T, nodes ...string) *fakeBalancer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	b := &fakeBalancer{listener: listener, nodes: nodes}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			n := int(b.accepted.Add(1)) - 1
			go b.serve(conn, b.nodes[min(n, len(b.nodes)-1)])
		}
	}()
	return b
}

// frame writes one frame: the size, then body.
func frame(conn net.Conn, body []byte) error {
	out := binary.BigEndian.AppendUint32(nil, uint32(len(body)))
	_, err := conn.Write(append(out, body...))
	return err
}

func str(out []byte, s string) []byte {
	out = binary.BigEndian.AppendUint16(out, uint16(len(s)))
	return append(out, s...)
}

// serve answers every request with OK: the SASL mechanisms, a tune with no heartbeat after the
// authentication, and the advertised node in the open response.
func (b *fakeBalancer) serve(conn net.Conn, advertised string) {
	defer func() { _ = conn.Close() }()
	host, port, _ := net.SplitHostPort(advertised)
	for {
		var size [4]byte
		if _, err := io.ReadFull(conn, size[:]); err != nil {
			return
		}
		body := make([]byte, binary.BigEndian.Uint32(size[:]))
		if _, err := io.ReadFull(conn, body); err != nil {
			return
		}
		key := binary.BigEndian.Uint16(body)
		if key&0x8000 != 0 { // the client's tune response
			continue
		}
		response := binary.BigEndian.AppendUint16(nil, key|0x8000)
		response = binary.BigEndian.AppendUint16(response, 1)
		response = append(response, body[4:8]...) // the correlation id
		response = binary.BigEndian.AppendUint16(response, 1)
		switch key {
		case 0x0012: // SASL handshake: the mechanisms
			response = str(binary.BigEndian.AppendUint32(response, 1), "PLAIN")
		case 0x0015: // open: the connection properties
			response = binary.BigEndian.AppendUint32(response, 2)
			response = str(str(response, "advertised_host"), host)
			response = str(str(response, "advertised_port"), port)
		}
		if err := frame(conn, response); err != nil {
			return
		}
		switch key {
		case 0x0013: // after the authentication, the broker tunes: no heartbeat
			tune := binary.BigEndian.AppendUint16(nil, 0x0014)
			tune = binary.BigEndian.AppendUint16(tune, 1)
			tune = binary.BigEndian.AppendUint32(tune, 1<<20)
			tune = binary.BigEndian.AppendUint32(tune, 0)
			if err := frame(conn, tune); err != nil {
				return
			}
		case 0x0016: // close
			return
		}
	}
}

func (b *fakeBalancer) store(t *testing.T) *EventStore {
	t.Helper()
	_, port, _ := net.SplitHostPort(b.listener.Addr().String())
	number, _ := strconv.Atoi(port)
	store, err := New(Config{Hosts: []string{"127.0.0.1"}, Port: number, LoadBalancer: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

// Through a load balancer, a connection that lands on another node is closed and the next one
// is tried, until one lands on the node asked for.
func TestALoadBalancerConnectionIsTriedAgainUntilItLandsOnTheNode(t *testing.T) {
	balancer := newFakeBalancer(t, "node-b:5552", "node-a:5552")
	store := balancer.store(t)
	connection, err := store.dialNode(context.Background(), "node-a:5552", storeConnection)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = connection.Close() }()
	if connection.Advertised() != "node-a:5552" || balancer.accepted.Load() != 2 {
		t.Fatalf("landed on %q after %d connections, want node-a:5552 after 2", connection.Advertised(), balancer.accepted.Load())
	}
}

// A node the load balancer never leads to fails after the tries.
func TestALoadBalancerThatNeverLandsOnTheNodeFails(t *testing.T) {
	balancer := newFakeBalancer(t, "node-b:5552")
	store := balancer.store(t)
	_, err := store.dialNode(context.Background(), "node-a:5552", storeConnection)
	if !errors.Is(err, snodra.ErrFailed) || !strings.Contains(err.Error(), "load balancer") {
		t.Fatalf("got %v, want ErrFailed naming the load balancer", err)
	}
	if got := balancer.accepted.Load(); got != loadBalancerTries {
		t.Fatalf("%d connections, want %d", got, loadBalancerTries)
	}
}
