package domain

import "errors"

var (
	ErrJobNotFound         = errors.New("job not found")
	ErrJobNotCancelable    = errors.New("job cannot be canceled")
	ErrMeasurementNotFound = errors.New("measurement not found")
	ErrResultsNotReady     = errors.New("job has not finished")
	ErrInvalidDomain       = errors.New("invalid domain")
	ErrQueueFull           = errors.New("job queue is full")
)
