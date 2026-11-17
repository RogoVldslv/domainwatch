package httpcheck

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"

	"domainwatch/internal/domain"
)

func TestDialContext(t *testing.T) {
	lookups, dials := 0, 0
	r := resolverFunc(func(_ context.Context, network, host string) ([]netip.Addr, error) {
		lookups++
		if network != "ip" || host != "example.com" {
			t.Errorf("lookup = %q %q", network, host)
		}
		return []netip.Addr{netip.MustParseAddr("8.8.8.8")}, nil
	})
	client, server := net.Pipe()
	t.Cleanup(func() { client.Close(); server.Close() })
	d := dialerFunc(func(_ context.Context, network, address string) (net.Conn, error) {
		dials++
		if network != "tcp" || address != "8.8.8.8:443" {
			t.Errorf("dial = %q %q", network, address)
		}
		return client, nil
	})
	checker := newChecker(r, d)
	conn, err := checker.dialContext(context.Background(), "tcp", "example.com:443")
	if err != nil || conn != client || lookups != 1 || dials != 1 {
		t.Fatalf("conn = %v, err = %v, lookups = %d, dials = %d", conn, err, lookups, dials)
	}
}

func TestCheckRejectsMixedDNSWithoutDial(t *testing.T) {
	r := resolverFunc(func(context.Context, string, string) ([]netip.Addr, error) {
		return []netip.Addr{netip.MustParseAddr("8.8.8.8"), netip.MustParseAddr("127.0.0.1")}, nil
	})
	dialed := false
	d := dialerFunc(func(context.Context, string, string) (net.Conn, error) { dialed = true; return nil, nil })
	c := newChecker(r, d)
	got, err := c.Check(context.Background(), domain.Target{Domain: "example.com", JobID: 42})
	if err != nil || got.Outcome != domain.PolicyDenied || got.JobID != 42 || dialed {
		t.Fatalf("got %+v, error %v, dialed %v", got, err, dialed)
	}
}

func TestCheckDNSFailureAndCancellation(t *testing.T) {
	r := resolverFunc(func(context.Context, string, string) ([]netip.Addr, error) { return nil, errors.New("failed") })
	d := dialerFunc(func(context.Context, string, string) (net.Conn, error) { t.Fatal("unexpected dial"); return nil, nil })
	c := newChecker(r, d)
	got, err := c.Check(context.Background(), domain.Target{Domain: "example.com"})
	if err != nil || got.Outcome != domain.DNSError {
		t.Fatalf("got %+v, error %v", got, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = c.Check(ctx, domain.Target{Domain: "example.com"})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v", err)
	}
}

func TestCheckRejectsInvalidDomains(t *testing.T) {
	c := newChecker(nil, nil)
	for _, name := range []string{"", "https://example.com", "example.com:443", "user@example.com", "127.0.0.1", "-example.com", "пример.рф"} {
		if _, err := c.Check(context.Background(), domain.Target{Domain: name}); err == nil {
			t.Errorf("accepted %q", name)
		}
	}
}

func TestDialContextRejectsInvalidInputBeforeLookup(t *testing.T) {
	lookups, dials := 0, 0
	r := resolverFunc(func(context.Context, string, string) ([]netip.Addr, error) {
		lookups++
		return nil, nil
	})
	d := dialerFunc(func(context.Context, string, string) (net.Conn, error) {
		dials++
		return nil, nil
	})
	checker := newChecker(r, d)
	for _, tt := range []struct{ network, address string }{
		{"udp", "example.com:443"},
		{"tcp", "example.com"},
		{"tcp", "example.com:80"},
	} {
		if conn, err := checker.dialContext(context.Background(), tt.network, tt.address); err == nil || conn != nil {
			t.Errorf("dialContext(%q, %q) = %v, %v; want error", tt.network, tt.address, conn, err)
		}
	}
	if lookups != 0 || dials != 0 {
		t.Fatalf("unexpected calls: lookups = %d, dials = %d", lookups, dials)
	}
}
