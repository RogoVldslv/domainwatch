// Package simulated имитирует проверки без запросов в сеть
package simulated

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"time"

	"domainwatch/internal/domain"
)

// Checker выдаёт одинаковые исходы и задержки для одних и тех же seed и seq
// Его можно вызывать из нескольких горутин: общего генератора случайных чисел нет
type Checker struct {
	seed     uint64
	maxDelay time.Duration
}

// New задаёт максимальную задержку. Ноль отключает ожидание.
func New(seed uint64, maxDelay time.Duration) (*Checker, error) {
	if maxDelay < 0 {
		return nil, errors.New("simulated: maximum delay must not be negative")
	}
	return &Checker{seed: seed, maxDelay: maxDelay}, nil
}

// Check возвращает результат симуляции или ошибку при отмене
func (c *Checker) Check(ctx context.Context, target domain.Target) (domain.Measurement, error) {
	if err := ctx.Err(); err != nil {
		return domain.Measurement{}, err
	}
	measurement, delay := c.result(target)
	if delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return domain.Measurement{}, ctx.Err()
		case <-timer.C:
		}
	}
	return measurement, nil
}

func (c *Checker) result(target domain.Target) (domain.Measurement, time.Duration) {
	var input [16]byte
	binary.BigEndian.PutUint64(input[:8], c.seed)
	binary.BigEndian.PutUint64(input[8:], uint64(target.Seq))
	digest := sha256.Sum256(input[:])
	outcomes := [...]domain.Outcome{
		domain.ResponseReceived, domain.ResponseReceived, domain.ResponseReceived,
		domain.DNSError, domain.ConnectError, domain.TLSError, domain.Timeout,
		domain.PolicyDenied,
	}
	result := domain.Measurement{Domain: target.Domain, Seq: target.Seq, Outcome: outcomes[int(digest[0])%len(outcomes)]}
	if result.Outcome == domain.ResponseReceived {
		statuses := [...]int{200, 301, 403, 451, 500}
		result.HTTPStatus = statuses[int(digest[1])%len(statuses)]
	}
	delay := time.Duration(binary.BigEndian.Uint64(digest[8:16]) % (uint64(c.maxDelay) + 1))
	// Duration хранит задержку симуляции, а не время реального запроса
	result.Duration = delay
	return result, delay
}
