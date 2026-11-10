package httpcheck

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
)

var ErrNoAddresses = errors.New("DNS returned no addresses")
var ErrPolicyDenied = errors.New("DNS returned a forbidden address")
var errDNS = errors.New("DNS lookup failed")

type resolver interface {
	LookupNetIP(context.Context, string, string) ([]netip.Addr, error)
}

func resolve(ctx context.Context, r resolver, domain string) ([]netip.Addr, error) {
	op := "httpcheck.resolve"
	ip, err := r.LookupNetIP(ctx, "ip", domain)
	if err != nil {
		return nil, fmt.Errorf("%s %q: %w: %w", op, domain, errDNS, err)
	}
	return ip, nil
}

func resolveAllowed(ctx context.Context, r resolver, domain string) ([]netip.Addr, error) {
	addresses, err := resolve(ctx, r, domain)
	if err != nil {
		return nil, err
	}
	if len(addresses) == 0 {
		return nil, ErrNoAddresses
	}
	if !addressesAllowed(addresses) {
		return nil, ErrPolicyDenied
	}
	return addresses, nil
}
