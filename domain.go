package main

import "domainwatch/internal/domain"

func normalizeDomain(rawDomain string) (string, error) {
	return domain.NormalizeDomain(rawDomain)
}
