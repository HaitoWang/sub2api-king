package smartws

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"golang.org/x/net/proxy"
)

// This tier is for handshakes whose request-specific fields are not known
// until dispatch. Do not send HTTP Upgrade or model data during preparation.
type readyTLS struct {
	conn  *tls.Conn
	addr  string
	until time.Time
}

func (n *readyTLS) close() {
	// Avoid waiting for a TLS close notification inside the pool mutex.
	_ = n.conn.NetConn().Close()
}

func (p *Pool) dropNetworkLocked(plan *warmPlan) {
	if plan.network != nil {
		plan.network.close()
		plan.network = nil
		p.networkReady--
	}
}

// Account for TCP/TLS inventory under the same lock as foreground capacity.
// A real request can always displace an idle network preparation.
func (p *Pool) reserveNetworkLocked(l *lease, account string, capacity int, now time.Time) {
	if p.networkReady == 0 {
		return
	}
	if plan := p.warm[account]; plan != nil && plan.network != nil {
		if l.profile == plan.key && now.Before(plan.network.until) && now.Before(plan.expires) && p.spareAllowedLocked(account, plan.capability, now) {
			l.network = plan.network
			plan.network = nil
			p.networkReady--
			p.counters["prewarm_tls_claimed"]++
			return
		}
		p.dropNetworkLocked(plan)
	}
	if len(p.connections)+p.opening+p.networkReady >= capacity {
		for _, plan := range p.warm {
			if plan.network != nil {
				p.dropNetworkLocked(plan)
				break
			}
		}
	}
}

// The stored connection has already traversed this exact profile's proxy.
// Keep the original request headers and validate the destination again.
func (n *readyTLS) bind(d *websocket.Dialer) {
	d.Proxy = nil
	d.NetDialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if network != "tcp" || addr != n.addr {
			return nil, errors.New("prewarmed TLS destination mismatch")
		}
		return n.conn, nil
	}
}

func prepareTLS(ctx context.Context, plan *warmPlan) (*readyTLS, error) {
	u, err := url.Parse(plan.target)
	if err != nil || u.Scheme != "wss" || plan.dialer.NetDialContext == nil {
		return nil, errors.New("unsupported prewarm route")
	}
	port := u.Port()
	if port == "" {
		port = "443"
	}
	addr := net.JoinHostPort(u.Hostname(), port)
	conn, err := dialNetwork(ctx, &plan.dialer, u, addr)
	if err != nil {
		return nil, err
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if plan.dialer.TLSClientConfig != nil {
		cfg = plan.dialer.TLSClientConfig.Clone()
	}
	if cfg.ServerName == "" {
		cfg.ServerName = u.Hostname()
	}
	secure := tls.Client(conn, cfg)
	if err := secure.HandshakeContext(ctx); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return &readyTLS{conn: secure, addr: addr, until: time.Now().Add(10 * time.Second)}, nil
}

type forwardDial func(context.Context, string, string) (net.Conn, error)

func (fn forwardDial) Dial(network, addr string) (net.Conn, error) {
	return fn(context.Background(), network, addr)
}
func (fn forwardDial) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	return fn(ctx, network, addr)
}

func dialNetwork(ctx context.Context, d *websocket.Dialer, u *url.URL, addr string) (net.Conn, error) {
	if d.Proxy == nil {
		return d.NetDialContext(ctx, "tcp", addr)
	}
	route, err := d.Proxy(&http.Request{URL: u})
	if err != nil || route == nil {
		return nil, errors.New("prewarm proxy unavailable")
	}
	switch route.Scheme {
	case "socks5", "socks5h":
		tunnel, err := proxy.FromURL(route, forwardDial(d.NetDialContext))
		if err != nil {
			return nil, err
		}
		cd, ok := tunnel.(proxy.ContextDialer)
		if !ok {
			return nil, errors.New("proxy cannot cancel prewarm")
		}
		return cd.DialContext(ctx, "tcp", addr)
	case "http":
		port := route.Port()
		if port == "" {
			port = "80"
		}
		conn, err := d.NetDialContext(ctx, "tcp", net.JoinHostPort(route.Hostname(), port))
		if err != nil {
			return nil, err
		}
		stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
		err = connectTunnel(conn, route, addr)
		if !stop() || err != nil {
			_ = conn.Close()
			return nil, errors.New("prewarm proxy tunnel unavailable")
		}
		return conn, nil
	default:
		return nil, errors.New("unsupported prewarm proxy")
	}
}

func connectTunnel(conn net.Conn, route *url.URL, addr string) error {
	req := &http.Request{Method: http.MethodConnect, URL: &url.URL{Opaque: addr}, Host: addr, Header: make(http.Header)}
	if pw, ok := route.User.Password(); ok {
		auth := base64.StdEncoding.EncodeToString([]byte(route.User.Username() + ":" + pw))
		req.Header.Set("Proxy-Authorization", "Basic "+auth)
	}
	if err := req.Write(conn); err != nil {
		return err
	}
	reader := bufio.NewReader(conn)
	resp, err := http.ReadResponse(reader, req)
	if err != nil {
		return err
	}
	reader.Reset(strings.NewReader(""))
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return errors.New("prewarm proxy declined CONNECT")
	}
	return nil
}
