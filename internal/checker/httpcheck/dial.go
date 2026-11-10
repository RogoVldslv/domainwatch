package httpcheck

import (
	"context"
	"fmt"
	"net"
)

type dialer interface {
	DialContext(ctx context.Context, network string, address string) (net.Conn, error)
}

func connect(ctx context.Context, r resolver, d dialer, domain string) (net.Conn, error) {
	op := "httpcheck.connect"
	address, err := resolveAllowed(ctx, r, domain)
	if err != nil {
		return nil, fmt.Errorf("%s:%w", op, err)
	}
	dialAddress := net.JoinHostPort(address[0].String(), "443")

	con, err := d.DialContext(ctx, "tcp", dialAddress)
	if err != nil {
		return nil, fmt.Errorf("%s:%w", op, err)
	}
	return con, nil
}
