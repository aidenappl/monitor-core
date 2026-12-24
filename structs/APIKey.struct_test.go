package structs

import "testing"

func TestScopeValid(t *testing.T) {
	for s, want := range map[Scope]bool{
		ScopeAdmin: true, ScopeIngest: true, ScopeRead: true,
		"": false, "write": false, "READ": false,
	} {
		if got := s.Valid(); got != want {
			t.Errorf("Scope(%q).Valid() = %v, want %v", s, got, want)
		}
	}
}
