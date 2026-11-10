package httpcheck

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"
)

type dialerFunc func(context.Context, string, string) (net.Conn, error)

func (f dialerFunc) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	return f(ctx, network, address)
}

func TestConnectUsesResolvedIP(t *testing.T) {
	ctx := context.Background()
	lookups := 0
	r := resolverFunc(func(gotCtx context.Context, network, host string) ([]netip.Addr, error) {
		lookups++
		if gotCtx != ctx || network != "ip" || host != "example.com" {
			t.Errorf("unexpected lookup: %q %q", network, host)
		}
		return []netip.Addr{netip.MustParseAddr("2606:4700:4700::1111")}, nil
	})
	client, server := net.Pipe()
	t.Cleanup(func() { client.Close(); server.Close() })
	d := dialerFunc(func(gotCtx context.Context, network, address string) (net.Conn, error) {
		if gotCtx != ctx || network != "tcp" || address != "[2606:4700:4700::1111]:443" {
			t.Errorf("unexpected dial: %q %q", network, address)
		}
		return client, nil
	})
	got, err := connect(ctx, r, d, "example.com")
	if err != nil || got != client || lookups != 1 {
		t.Fatalf("connection = %v, error = %v, lookups = %d", got, err, lookups)
	}
}

func TestConnectRejectsMixedAddressesBeforeDial(t *testing.T) {
	r := resolverFunc(func(context.Context, string, string) ([]netip.Addr, error) {
		return []netip.Addr{netip.MustParseAddr("8.8.8.8"), netip.MustParseAddr("127.0.0.1")}, nil
	})
	dialed := false
	d := dialerFunc(func(context.Context, string, string) (net.Conn, error) {
		dialed = true
		return nil, nil
	})
	got, err := connect(context.Background(), r, d, "example.com")
	if got != nil || !errors.Is(err, ErrPolicyDenied) || dialed {
		t.Fatalf("connection = %v, error = %v, dialed = %t", got, err, dialed)
	}
}

func TestConnectWrapsDialError(t *testing.T) {
	wantErr := errors.New("dial failed")
	r := resolverFunc(func(context.Context, string, string) ([]netip.Addr, error) {
		return []netip.Addr{netip.MustParseAddr("8.8.8.8")}, nil
	})
	d := dialerFunc(func(context.Context, string, string) (net.Conn, error) {
		return nil, wantErr
	})
	got, err := connect(context.Background(), r, d, "example.com")
	if got != nil || !errors.Is(err, wantErr) {
		t.Fatalf("connection = %v, error = %v; want wrapped dial error", got, err)
	}
}
