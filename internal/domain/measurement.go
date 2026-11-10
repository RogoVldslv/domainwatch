package domain

import (
	"net/netip"
	"time"
)

const (
	InvalidInput     Outcome = "invalid_input"
	ResponseReceived Outcome = "response_received"
	DNSError         Outcome = "dns_error"
	Timeout          Outcome = "timeout"
	ConnectError     Outcome = "connect_error"
	TLSError         Outcome = "tls_error"
	HTTPError        Outcome = "http_error"
	PolicyDenied     Outcome = "policy_denied"
	Canceled         Outcome = "canceled"
)

type Outcome string

type Target struct {
	Domain string
	Seq    int64
}

type Measurement struct {
	Domain     string
	Seq        int64
	Outcome    Outcome
	HTTPStatus int
	StartedAt  time.Time
	Duration   time.Duration
	RemoteIP   netip.Addr
}
