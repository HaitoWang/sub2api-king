// Package upstreamnet shares upstream TCP liveness policy across HTTP and WS.
package upstreamnet

import (
	"net"
	"time"
)

// NewDialer bounds connection establishment and probes unresponsive TCP peers.
// A healthy peer acknowledging probes can keep generating for longer than the
// TCP user timeout; this does not impose an application response deadline.
func NewDialer(connectTimeout time.Duration) *net.Dialer {
	return &net.Dialer{
		Timeout: connectTimeout,
		KeepAliveConfig: net.KeepAliveConfig{
			Enable: true, Idle: upstreamKeepAliveIdle,
			Interval: upstreamKeepAliveInterval, Count: upstreamKeepAliveCount,
		},
		Control: upstreamDialControl,
	}
}
