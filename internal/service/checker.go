package service

import (
	"context"
	"domainwatch/internal/domain"
)

type Checker interface {
	Check(context.Context, domain.Target) (domain.Measurement, error)
}
