package httpcheck

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"domainwatch/internal/domain"
)

// Проверяем TLS в памяти через net.Pipe  тестовый dialer не ходит в сеть
// и недоступен через рабочий API
func localChecker(t *testing.T, trust bool, handler func(net.Conn, *http.Request)) *Checker {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	certTemplate := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "example.com"}, DNSNames: []string{"example.com"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, BasicConstraintsValid: true}
	der, err := x509.CreateCertificate(rand.Reader, certTemplate, certTemplate, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := tls.X509KeyPair(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}))
	if err != nil {
		t.Fatal(err)
	}
	r := resolverFunc(func(context.Context, string, string) ([]netip.Addr, error) {
		return []netip.Addr{netip.MustParseAddr("8.8.8.8")}, nil
	})
	d := dialerFunc(func(ctx context.Context, network, address string) (net.Conn, error) {
		client, server := net.Pipe()
		// Не даём записи TLS-сообщений зависнуть.
		server.SetDeadline(time.Now().Add(time.Second))
		go func() {
			defer server.Close()
			conn := tls.Server(server, &tls.Config{Certificates: []tls.Certificate{cert}, MaxVersion: tls.VersionTLS12})
			req, err := http.ReadRequest(bufio.NewReader(conn))
			if err != nil {
				return
			}
			defer req.Body.Close()
			handler(conn, req)
		}()
		return client, nil
	})
	c := newChecker(r, d)
	if trust {
		roots := x509.NewCertPool()
		parsed, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatal(err)
		}
		roots.AddCert(parsed)
		c.client.Transport.(*http.Transport).TLSClientConfig = &tls.Config{RootCAs: roots}
	}
	t.Cleanup(c.CloseIdleConnections)
	return c
}

func TestCheckHTTPStatusAndRedirect(t *testing.T) {
	var calls atomic.Int32
	c := localChecker(t, true, func(conn net.Conn, r *http.Request) {
		calls.Add(1)
		if r.Host != "example.com" || r.URL.Path != "/" {
			t.Errorf("request host = %q, path = %q", r.Host, r.URL.Path)
		}
		if got := conn.(*tls.Conn).ConnectionState().ServerName; got != "example.com" {
			t.Errorf("TLS SNI = %q, want example.com", got)
		}
		fmt.Fprint(conn, "HTTP/1.1 302 Found\r\nLocation: /other\r\nContent-Length: 0\r\n\r\n")
	})
	got, err := c.Check(context.Background(), domain.Target{Domain: "example.com"})
	if err != nil || got.Outcome != domain.ResponseReceived || got.HTTPStatus != http.StatusFound || calls.Load() != 1 {
		t.Fatalf("measurement = %+v, error = %v, requests = %d", got, err, calls.Load())
	}
}

func TestCheckRejectsBadCertificate(t *testing.T) {
	c := localChecker(t, false, func(conn net.Conn, r *http.Request) { fmt.Fprint(conn, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n") })
	got, err := c.Check(context.Background(), domain.Target{Domain: "example.com"})
	if err != nil || got.Outcome != domain.TLSError || got.HTTPStatus != 0 {
		t.Fatalf("measurement = %+v, error = %v", got, err)
	}
}

func TestCheckHTTPForbiddenIsResponse(t *testing.T) {
	c := localChecker(t, true, func(conn net.Conn, r *http.Request) {
		fmt.Fprint(conn, "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
	})
	got, err := c.Check(context.Background(), domain.Target{Domain: "example.com"})
	if err != nil || got.Outcome != domain.ResponseReceived || got.HTTPStatus != 403 {
		t.Fatalf("measurement = %+v, error = %v", got, err)
	}
}

func TestCheckHTTPFailureAfterTLS(t *testing.T) {
	c := localChecker(t, true, func(conn net.Conn, r *http.Request) {
		fmt.Fprint(conn, "not-an-http-response\r\n\r\n")
	})
	got, err := c.Check(context.Background(), domain.Target{Domain: "example.com"})
	if err != nil || got.Outcome != domain.HTTPError || got.HTTPStatus != 0 {
		t.Fatalf("measurement = %+v, error = %v", got, err)
	}
}

func TestCheckCancellationDuringRequest(t *testing.T) {
	started := make(chan struct{})
	c := localChecker(t, true, func(conn net.Conn, r *http.Request) { close(started); var b [1]byte; conn.Read(b[:]) })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() { _, err := c.Check(ctx, domain.Target{Domain: "example.com"}); result <- err }()
	select {
	case <-started:
	case err := <-result:
		t.Fatalf("request failed early: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("request did not start")
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancellation did not finish")
	}
}
