package transport

import (
	"context"
	"net"
)

// SocketNetwork is a Network over real TCP and UDP sockets.
type SocketNetwork struct {
	// TCP configures stream connections and listeners.
	TCP TCPConfig
	// UDP configures datagram endpoints.
	UDP UDPConfig
}

// NewSocketNetwork returns a socket-backed Network with the given configs.
func NewSocketNetwork(tcp TCPConfig, udp UDPConfig) *SocketNetwork {
	return &SocketNetwork{TCP: tcp, UDP: udp}
}

// Listen starts a TCP listener on address.
func (n *SocketNetwork) Listen(ctx context.Context, address string) (Listener, error) {
	var lc net.ListenConfig
	l, err := lc.Listen(ctx, "tcp", address)
	if err != nil {
		return nil, err
	}
	return NewTCPListener(l, n.TCP), nil
}

// Dial connects to the TCP address.
func (n *SocketNetwork) Dial(ctx context.Context, address string) (Conn, error) {
	var d net.Dialer
	c, err := d.DialContext(ctx, "tcp", address)
	if err != nil {
		return nil, err
	}
	return NewTCPConn(c, n.TCP), nil
}

// ListenPacket opens a UDP endpoint on address.
func (n *SocketNetwork) ListenPacket(ctx context.Context, address string) (PacketConn, error) {
	var lc net.ListenConfig
	c, err := lc.ListenPacket(ctx, "udp", address)
	if err != nil {
		return nil, err
	}
	return NewUDPConn(c, n.UDP), nil
}

// ResolvePacketAddr resolves a UDP "host:port" address.
func (n *SocketNetwork) ResolvePacketAddr(address string) (net.Addr, error) {
	return net.ResolveUDPAddr("udp", address)
}
