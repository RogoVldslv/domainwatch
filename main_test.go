package main

import (
	"strings"
	"testing"
)

func TestNormalizeDomain(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    string
		wantErr bool
	}{
		{
			name:  "normalizes ASCII domain",
			input: "  Example.COM.  ",
			want:  "example.com",
		},
		{
			name:  "converts Cyrillic domain to ASCII",
			input: "ПРИМЕР.РФ",
			want:  "xn--e1afmkfd.xn--p1ai",
		},
		{
			name:  "accepts punycode domain",
			input: "xn--e1afmkfd.xn--p1ai",
			want:  "xn--e1afmkfd.xn--p1ai",
		},
		{
			name:  "accepts Unicode dot inside domain",
			input: "example。com",
			want:  "example.com",
		},
		{
			name:  "accepts Unicode trailing dot",
			input: "example.com。",
			want:  "example.com",
		},
		{
			name:    "rejects empty input",
			input:   "   ",
			wantErr: true,
		},
		{
			name:    "rejects empty label",
			input:   "example..com",
			wantErr: true,
		},
		{
			name:    "rejects two trailing dots",
			input:   "example.com..",
			wantErr: true,
		},
		{
			name:    "rejects two Unicode trailing dots",
			input:   "example.com。。",
			wantErr: true,
		},
		{
			name:    "rejects leading dot",
			input:   ".example.com",
			wantErr: true,
		},
		{
			name:    "rejects leading hyphen",
			input:   "-site.com",
			wantErr: true,
		},
		{
			name:    "rejects trailing hyphen",
			input:   "site-.com",
			wantErr: true,
		},
		{
			name:  "accepts hyphen inside label",
			input: "my-site.com",
			want:  "my-site.com",
		},
		{
			name:    "rejects invalid character",
			input:   "example!.com",
			wantErr: true,
		},
		{
			name:    "rejects URL",
			input:   "https://example.com/path",
			wantErr: true,
		},
		{
			name:    "rejects path",
			input:   "example.com/path",
			wantErr: true,
		},
		{
			name:    "rejects user information",
			input:   "user@example.com",
			wantErr: true,
		},
		{
			name:    "rejects wildcard",
			input:   "*.example.com",
			wantErr: true,
		},
		{
			name:    "rejects whitespace inside domain",
			input:   "example .com",
			wantErr: true,
		},
		{
			name:    "rejects port",
			input:   "example.com:443",
			wantErr: true,
		},
		{
			name:    "rejects IPv4",
			input:   "192.0.2.1",
			wantErr: true,
		},
		{
			name:    "rejects IPv4 with trailing dot",
			input:   "192.0.2.1.",
			wantErr: true,
		},
		{
			name:    "rejects IPv6",
			input:   "2001:db8::1",
			wantErr: true,
		},
		{
			name:  "accepts label of 63 bytes",
			input: strings.Repeat("a", 63) + ".com",
			want:  strings.Repeat("a", 63) + ".com",
		},
		{
			name:    "rejects label of 64 bytes",
			input:   strings.Repeat("a", 64) + ".com",
			wantErr: true,
		},
		{
			name: "accepts domain of 253 bytes",
			input: strings.Repeat("a", 63) + "." +
				strings.Repeat("b", 63) + "." +
				strings.Repeat("c", 63) + "." +
				strings.Repeat("d", 61),
			want: strings.Repeat("a", 63) + "." +
				strings.Repeat("b", 63) + "." +
				strings.Repeat("c", 63) + "." +
				strings.Repeat("d", 61),
		},
		{
			name: "rejects domain of 254 bytes",
			input: strings.Repeat("a", 63) + "." +
				strings.Repeat("b", 63) + "." +
				strings.Repeat("c", 63) + "." +
				strings.Repeat("d", 62),
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := normalizeDomain(tt.input)

			if (err != nil) != tt.wantErr {
				t.Errorf("normalizeDomain(%q) error = %v, wantErr %v", tt.input, err, tt.wantErr)
			}

			if got != tt.want {
				t.Errorf("normalizeDomain(%q) = %q, want %q", tt.input, got, tt.want)
			}
		})
	}
}
