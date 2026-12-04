package spill

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestDepth_Empty(t *testing.T) {
	tests := []struct {
		name  string
		depth Depth
		want  bool
	}{
		{"all zero", Depth{}, true},
		{"visible", Depth{Visible: 1}, false},
		{"in flight", Depth{NotVisible: 1}, false},
		{"delayed", Depth{Delayed: 1}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.depth.Empty())
		})
	}
}

func TestDepth_Total(t *testing.T) {
	assert.Equal(t, int64(6), Depth{Visible: 1, NotVisible: 2, Delayed: 3}.Total())
}
