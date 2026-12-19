package store

import (
	"net"
	"time"

	"github.com/hashicorp/raft"
)

// nameStreamLayer is the TCP connection layer under Raft's NetworkTransport.
// It exists so a node can advertise a host *name* ("a1:7000") instead of an IP.
//
// raft.NewTCPTransport only accepts an advertise address that is a literal IP,
// and that address is stored in the cluster configuration on disk. In Docker a
// container's IP can change on restart, so a stored IP would break the group;
// a container name stays the same (D13).
type nameStreamLayer struct {
	net.Listener          // accepts incoming Raft connections on the bind address
	advertise    nameAddr // what other nodes are told to dial
}

// Dial opens an outgoing Raft connection. The name in address is resolved
// here, at dial time, so it always finds the peer's current IP.
func (l *nameStreamLayer) Dial(address raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	return net.DialTimeout("tcp", string(address), timeout)
}

// Addr is what NetworkTransport reports as this node's address
// (transport.LocalAddr()), e.g. in the bootstrap configuration.
func (l *nameStreamLayer) Addr() net.Addr {
	return l.advertise
}

// nameAddr is a net.Addr that keeps a "host:port" string as it is.
type nameAddr string

func (a nameAddr) Network() string { return "tcp" }
func (a nameAddr) String() string  { return string(a) }

// newNameStreamLayer listens on bind (e.g. "0.0.0.0:7000") and advertises
// advertise (e.g. "a1:7000").
func newNameStreamLayer(bind, advertise string) (*nameStreamLayer, error) {
	ln, err := net.Listen("tcp", bind)
	if err != nil {
		return nil, err
	}
	return &nameStreamLayer{Listener: ln, advertise: nameAddr(advertise)}, nil
}

var _ raft.StreamLayer = (*nameStreamLayer)(nil)
