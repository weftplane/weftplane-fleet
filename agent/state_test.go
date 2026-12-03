package agent

import "testing"

func TestStateName(t *testing.T) {
	cases := []struct {
		name string
		st   *State
		want string
	}{
		{"nil state is bootstrapping", nil, "bootstrapping"},
		{"fresh state is bootstrapping", &State{}, "bootstrapping"},
		{"dormant wins over applied", &State{LastApplied: 7, Dormant: true}, "dormant"},
		{"applied is connected", &State{LastApplied: 7}, "connected"},
	}
	for _, tc := range cases {
		if got := StateName(tc.st); got != tc.want {
			t.Errorf("%s: StateName = %q, want %q", tc.name, got, tc.want)
		}
	}
}
