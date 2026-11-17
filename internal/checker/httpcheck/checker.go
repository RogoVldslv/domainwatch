package httpcheck

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"time"

	"domainwatch/internal/domain"
)

type Checker struct {
	resolver resolver
	dialer   dialer
	client   *http.Client
}

func newChecker(r resolver, d dialer) *Checker {
	c := &Checker{resolver: r, dialer: d}
	transport := &http.Transport{
		Proxy:                  nil,
		DialContext:            c.dialContext,
		DisableKeepAlives:      true,
		MaxConnsPerHost:        32,
		MaxIdleConns:           32,
		MaxIdleConnsPerHost:    2,
		IdleConnTimeout:        30 * time.Second,
		TLSHandshakeTimeout:    5 * time.Second,
		ResponseHeaderTimeout:  5 * time.Second,
		MaxResponseHeaderBytes: 64 << 10,
	}
	c.client = &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	return c
}

// New создаёт checker с общим HTTP-клиентом и транспортом
func New() *Checker {
	return newChecker(net.DefaultResolver, &net.Dialer{Timeout: 5 * time.Second})
}

// CloseIdleConnections закрывает простаивающие соединения
func (c *Checker) CloseIdleConnections() { c.client.CloseIdleConnections() }

func (c *Checker) dialContext(ctx context.Context, network string, address string) (net.Conn, error) {
	if network != "tcp" {
		return nil, fmt.Errorf("httpcheck.dialContext: unsupported network %q", network)
	}
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, fmt.Errorf("httpcheck.dialContext: invalid address %q: %w", address, err)
	}
	if port != "443" {
		return nil, fmt.Errorf("httpcheck.dialContext: unsupported port %q", port)
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return connect(ctx, c.resolver, c.dialer, host)
}

// Check принимает нормализованный ASCII-домен. Отмена контекста вернёт ошибку,
// а таймаут проверки и сетевые ошибки попадут в результат
func (c *Checker) Check(ctx context.Context, target domain.Target) (measurement domain.Measurement, err error) {
	if !validDomain(target.Domain) {
		return domain.Measurement{}, fmt.Errorf("httpcheck: invalid normalized domain %q", target.Domain)
	}
	if err := ctx.Err(); err != nil {
		return domain.Measurement{}, err
	}
	started := time.Now()
	measurement = domain.Measurement{Domain: target.Domain, Seq: target.Seq, JobID: target.JobID, StartedAt: started}
	defer func() { measurement.Duration = time.Since(started) }()
	checkCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var mu sync.Mutex
	var remoteIP netip.Addr
	var tlsErr error
	var tlsDone bool
	trace := &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			if addr, ok := info.Conn.RemoteAddr().(*net.TCPAddr); ok {
				if ip, ok := netip.AddrFromSlice(addr.IP); ok {
					mu.Lock()
					remoteIP = ip.Unmap()
					mu.Unlock()
				}
			}
		},
		TLSHandshakeDone: func(_ tls.ConnectionState, e error) { mu.Lock(); tlsDone = true; tlsErr = e; mu.Unlock() },
	}
	checkCtx = httptrace.WithClientTrace(checkCtx, trace)
	u := url.URL{Scheme: "https", Host: target.Domain, Path: "/"}
	req, err := http.NewRequestWithContext(checkCtx, http.MethodGet, u.String(), nil)
	if err != nil {
		return domain.Measurement{}, fmt.Errorf("httpcheck request: %w", err)
	}
	resp, requestErr := c.client.Do(req)
	mu.Lock()
	measurement.RemoteIP = remoteIP
	handshakeErr := tlsErr
	handshakeDone := tlsDone
	mu.Unlock()
	if ctx.Err() != nil {
		if resp != nil {
			resp.Body.Close()
		}
		return domain.Measurement{}, ctx.Err()
	}
	if requestErr == nil {
		defer resp.Body.Close()
		measurement.Outcome = domain.ResponseReceived
		measurement.HTTPStatus = resp.StatusCode
		return measurement, nil
	}
	var networkErr net.Error
	if errors.Is(requestErr, context.DeadlineExceeded) || errors.Is(checkCtx.Err(), context.DeadlineExceeded) || (errors.As(requestErr, &networkErr) && networkErr.Timeout()) {
		measurement.Outcome = domain.Timeout
	} else if errors.Is(requestErr, ErrPolicyDenied) {
		measurement.Outcome = domain.PolicyDenied
	} else if errors.Is(requestErr, errDNS) || errors.Is(requestErr, ErrNoAddresses) {
		measurement.Outcome = domain.DNSError
	} else if handshakeErr != nil {
		measurement.Outcome = domain.TLSError
	} else if handshakeDone {
		measurement.Outcome = domain.HTTPError
	} else {
		measurement.Outcome = domain.ConnectError
	}
	return measurement, nil
}

func validDomain(host string) bool {
	if len(host) == 0 || len(host) > 253 {
		return false
	}
	if _, err := netip.ParseAddr(host); err == nil {
		return false
	}
	for _, label := range strings.Split(host, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, ch := range label {
			if !(ch >= 'a' && ch <= 'z' || ch >= '0' && ch <= '9' || ch == '-') {
				return false
			}
		}
	}
	return true
}
