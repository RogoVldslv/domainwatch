package domain

import (
	"errors"
	"net/netip"
	"time"
)

const (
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
	JobID  int64
}

const MaxTargetPageSize = 1000
const MaxMeasurementPageSize = 1000

var ErrResultsNotReady = errors.New("job has not finished")

type Measurement struct {
	Domain     string
	Seq        int64
	JobID      int64
	Outcome    Outcome
	HTTPStatus int
	StartedAt  time.Time
	Duration   time.Duration
	RemoteIP   netip.Addr
}
