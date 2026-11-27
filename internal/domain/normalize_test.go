package domain

import (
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
			name:    "simple ascii lowercase",
			input:   "example.com",
			want:    "example.com",
			wantErr: false,
		},
		{
			name:    "trimmed spaces and uppercase",
			input:   "  Example.COM  ",
			want:    "example.com",
			wantErr: false,
		},
		{
			name:    "trailing dot removed",
			input:   "example.com.",
			want:    "example.com",
			wantErr: false,
		},
		{
			name:    "subdomain",
			input:   "sub.domain.example.com",
			want:    "sub.domain.example.com",
			wantErr: false,
		},
		{
			name:    "valid idn unicode to punycode",
			input:   "пример.рф",
			want:    "xn--e1afmkfd.xn--p1ai",
			wantErr: false,
		},
		{
			name:    "valid punycode input",
			input:   "xn--e1afmkfd.xn--p1ai",
			want:    "xn--e1afmkfd.xn--p1ai",
			wantErr: false,
		},
		{
			name:    "empty string",
			input:   "",
			wantErr: true,
		},
		{
			name:    "ipv4 address rejected",
			input:   "127.0.0.1",
			wantErr: true,
		},
		{
			name:    "ipv6 address rejected",
			input:   "::1",
			wantErr: true,
		},
		{
			name:    "url with scheme rejected",
			input:   "https://example.com",
			wantErr: true,
		},
		{
			name:    "port rejected",
			input:   "example.com:443",
			wantErr: true,
		},
		{
			name:    "userinfo rejected",
			input:   "user@example.com",
			wantErr: true,
		},
		{
			name:    "leading dash in label rejected",
			input:   "-example.com",
			wantErr: true,
		},
		{
			name:    "trailing dash in label rejected",
			input:   "example-.com",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := NormalizeDomain(tt.input)
			if (err != nil) != tt.wantErr {
				t.Fatalf("NormalizeDomain(%q) error = %v, wantErr %v", tt.input, err, tt.wantErr)
			}
			if !tt.wantErr && got != tt.want {
				t.Fatalf("NormalizeDomain(%q) = %q, want %q", tt.input, got, tt.want)
			}
		})
	}
}
