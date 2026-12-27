package routes

import (
	"errors"
	"testing"
)

func TestIsClientQueryError(t *testing.T) {
	tests := []struct {
		err  string
		want bool
	}{
		{"numeric aggregation only supported on data.* fields", true},
		{"unsupported operator: like", true},
		{"invalid field: foo", true},
		{"field is required for sum aggregation", true},
		{"too many group by fields (max 10)", true},
		{"time range too large (max 720h0m0s)", true},
		{"query failed: dial tcp: connection refused", false},
	}
	for _, tt := range tests {
		t.Run(tt.err, func(t *testing.T) {
			if got := isClientQueryError(errors.New(tt.err)); got != tt.want {
				t.Errorf("isClientQueryError(%q) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}
