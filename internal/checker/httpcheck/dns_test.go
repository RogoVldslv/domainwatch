package httpcheck

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"reflect"
	"testing"
)

var _ resolver = net.DefaultResolver

type resolverFunc func(context.Context, string, string) ([]netip.Addr, error)

func (f resolverFunc) LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error) {
	return f(ctx, network, host)
}

func TestResolvePassesArgumentsAndReturnsAddresses(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	want := []netip.Addr{netip.MustParseAddr("192.0.2.1"), netip.MustParseAddr("2001:db8::1")}
	calls := 0
	r := resolverFunc(func(gotCtx context.Context, network, domain string) ([]netip.Addr, error) {
		calls++
		if gotCtx != ctx || network != "ip" || domain != "example.com" {
			t.Errorf("got context %v, network %q, domain %q", gotCtx, network, domain)
		}
		return want, nil
	})
	got, err := resolve(ctx, r, "example.com")
	if err != nil || calls != 1 || !reflect.DeepEqual(got, want) {
		t.Fatalf("addresses = %v, error = %v, calls = %d", got, err, calls)
	}
}

func TestResolveWrapsError(t *testing.T) {
	wantErr := errors.New("lookup failed")
	r := resolverFunc(func(context.Context, string, string) ([]netip.Addr, error) {
		return nil, wantErr
	})
	got, err := resolve(context.Background(), r, "example.com")
	if got != nil || !errors.Is(err, wantErr) {
		t.Fatalf("addresses = %v, error = %v; want nil addresses and wrapped error", got, err)
	}
}

func TestResolveAllowed(t *testing.T) {
	lookupErr := errors.New("lookup failed")
	public := netip.MustParseAddr("8.8.8.8")
	private := netip.MustParseAddr("127.0.0.1")
	tests := []struct {
		name      string
		addresses []netip.Addr
		lookupErr error
		wantErr   error
	}{
		{"public", []netip.Addr{public}, nil, nil},
		{"DNS error", nil, lookupErr, lookupErr},
		{"no addresses", nil, nil, ErrNoAddresses},
		{"mixed addresses", []netip.Addr{public, private}, nil, ErrPolicyDenied},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := resolverFunc(func(context.Context, string, string) ([]netip.Addr, error) {
				return tt.addresses, tt.lookupErr
			})
			got, err := resolveAllowed(context.Background(), r, "example.com")
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("error = %v, want %v", err, tt.wantErr)
			}
			if tt.wantErr != nil {
				if got != nil {
					t.Fatalf("addresses = %v, want nil on error", got)
				}
				return
			}
			if !reflect.DeepEqual(got, tt.addresses) {
				t.Fatalf("addresses = %v, want %v", got, tt.addresses)
			}
		})
	}
}
