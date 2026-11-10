package domain

import (
	"fmt"
	"net/netip"
	"strings"

	"golang.org/x/net/idna"
)

// NormalizeDomain приводит имя к ASCII и проверяет его формат.
func NormalizeDomain(raw string) (string, error) {
	name, err := idna.Lookup.ToASCII(strings.ToLower(strings.TrimSpace(raw)))
	if err != nil {
		return "", fmt.Errorf("normalize domain: %w", err)
	}
	name = strings.TrimSuffix(name, ".")
	if _, err := netip.ParseAddr(name); err == nil {
		return "", fmt.Errorf("normalize domain: IP address is not allowed")
	}
	if len(name) == 0 || len(name) > 253 {
		return "", fmt.Errorf("normalize domain: invalid domain length")
	}
	for _, label := range strings.Split(name, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return "", fmt.Errorf("normalize domain: invalid label")
		}
		for _, ch := range label {
			if !(ch >= 'a' && ch <= 'z' || ch >= '0' && ch <= '9' || ch == '-') {
				return "", fmt.Errorf("normalize domain: invalid character")
			}
		}
	}
	return name, nil
}
