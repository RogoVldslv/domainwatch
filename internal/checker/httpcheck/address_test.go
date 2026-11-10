package httpcheck

import (
	"net/netip"
	"testing"
)

func TestIsForbidden(t *testing.T) {
	tests := []struct {
		name string
		addr netip.Addr
		want bool
	}{
		{"invalid", netip.Addr{}, true},
		{"IPv4 loopback", netip.MustParseAddr("127.0.0.1"), true},
		{"IPv6 loopback", netip.MustParseAddr("::1"), true},
		{"IPv4 private", netip.MustParseAddr("192.168.1.1"), true},
		{"IPv6 private", netip.MustParseAddr("fd00::1"), true},
		{"mapped IPv4 private", netip.MustParseAddr("::ffff:192.168.1.1"), true},
		{"IPv4 link local", netip.MustParseAddr("169.254.1.1"), true},
		{"IPv6 link local", netip.MustParseAddr("fe80::1"), true},
		{"IPv4 multicast", netip.MustParseAddr("224.0.0.1"), true},
		{"IPv6 multicast", netip.MustParseAddr("ff02::1"), true},
		{"IPv4 unspecified", netip.MustParseAddr("0.0.0.0"), true},
		{"IPv6 unspecified", netip.MustParseAddr("::"), true},
		{"shared IPv4 range start", netip.MustParseAddr("100.64.0.0"), true},
		{"shared IPv4 range end", netip.MustParseAddr("100.127.255.255"), true},
		{"before shared IPv4 range", netip.MustParseAddr("100.63.255.255"), false},
		{"after shared IPv4 range", netip.MustParseAddr("100.128.0.0"), false},
		{"documentation IPv4", netip.MustParseAddr("192.0.2.1"), true},
		{"mapped documentation IPv4", netip.MustParseAddr("::ffff:192.0.2.1"), true},
		{"this network", netip.MustParseAddr("0.1.2.3"), true},
		{"benchmarking", netip.MustParseAddr("198.18.0.1"), true},
		{"documentation IPv4 second range", netip.MustParseAddr("198.51.100.1"), true},
		{"documentation IPv4 third range", netip.MustParseAddr("203.0.113.1"), true},
		{"reserved IPv4", netip.MustParseAddr("240.0.0.1"), true},
		{"discard IPv6", netip.MustParseAddr("100::1"), true},
		{"documentation IPv6", netip.MustParseAddr("2001:db8::1"), true},
		{"documentation IPv6 second range", netip.MustParseAddr("3fff::1"), true},
		{"NAT64 well known prefix", netip.MustParseAddr("64:ff9b::c000:201"), true},
		{"NAT64 local prefix", netip.MustParseAddr("64:ff9b:1::1"), true},
		{"6to4 prefix", netip.MustParseAddr("2002:c000:201::1"), true},
		{"public IPv4", netip.MustParseAddr("8.8.8.8"), false},
		{"public IPv6", netip.MustParseAddr("2606:4700:4700::1111"), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isForbidden(tt.addr); got != tt.want {
				t.Errorf("isForbidden(%v) = %v, want %v", tt.addr, got, tt.want)
			}
		})
	}
}

func TestAddressesAllowed(t *testing.T) {
	public4 := netip.MustParseAddr("8.8.8.8")
	public6 := netip.MustParseAddr("2606:4700:4700::1111")
	private := netip.MustParseAddr("127.0.0.1")
	tests := []struct {
		name      string
		addresses []netip.Addr
		want      bool
	}{
		{"empty", nil, false},
		{"public IPv4 and IPv6", []netip.Addr{public4, public6}, true},
		{"forbidden IPv4", []netip.Addr{private}, false},
		{"forbidden after public", []netip.Addr{public4, private}, false},
		{"forbidden before public", []netip.Addr{private, public6}, false},
		{"invalid", []netip.Addr{public4, {}}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := addressesAllowed(tt.addresses); got != tt.want {
				t.Errorf("addressesAllowed(%v) = %v, want %v", tt.addresses, got, tt.want)
			}
		})
	}
}
