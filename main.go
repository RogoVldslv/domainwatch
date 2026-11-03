package main

import (
	"bufio"
	"fmt"
	"net/netip"
	"os"
	"regexp"
	"strings"

	"golang.org/x/net/idna"
)

func normalizeDomain(rawDomain string) (string, error) {
	op := "main.normalizeDomain"
	domain := strings.ToLower(
		strings.TrimSpace(rawDomain))

	domain, err := idna.Lookup.ToASCII(domain)

	if err != nil {
		return "", fmt.Errorf("%s: %w", op, err)
	}

	domain = strings.TrimSuffix(domain, ".")

	_, err = netip.ParseAddr(domain)

	if err == nil {
		return "", fmt.Errorf("%s: %s", op, "ip is not allowed")
	}

	if domain == "" {
		return "", fmt.Errorf("%s: %s", op, "domain is empty")
	}
	if len(domain)+2 >= 256 { // len − points + labelLengtgBytes + rootLabel = len - points + (points + 1) + 1 = len + 2
		return "", fmt.Errorf("%s: %s", op, "domain is longer then 255 bytes")
	}
	domainSplit := strings.Split(domain, ".")

	for _, label := range domainSplit {
		if label == "" { // example..com
			return "", fmt.Errorf("%s: %s", op, "empty domain label")
		}
		if len(label) >= 64 {
			return "", fmt.Errorf("%s: %s", op, "domain label is longer then 63")
		}
		matched, err := regexp.MatchString("^[a-z0-9-]+$", label)
		if err != nil {
			return "", fmt.Errorf("%s: %w", op, err)
		}
		if !matched {
			return "", fmt.Errorf("%s: %s", op, "domain label contains invalid characters")
		}
	}
	//if err != nil {
	//	return "", fmt.Errorf("%s: %w", op, err)
	//}
	return domain, nil
}
func longString(symbol string, n int) string {
	var result string
	for i := 1; i <= n; i++ {
		result = result + symbol
	}
	return result
}

func main() {
	result, err := normalizeDomain("192.168.0.")
	if err != nil {
		fmt.Println(err)
	}
	fmt.Println(result)
	reader := bufio.NewReader(os.Stdin)

	for {
		input, err := reader.ReadString('\n')
		if err != nil {
			fmt.Println(err)
			break
		}
		result, err = normalizeDomain(input)
		if err != nil {
			fmt.Println(err)
		}
		fmt.Println(result)
	}

}
