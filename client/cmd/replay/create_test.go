package replay

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestMergePresetIntoJobConfig(t *testing.T) {
	t.Run("returns original jobConfig when preset is empty", func(t *testing.T) {
		got, err := mergePresetIntoJobConfig("EXECUTION_PROJECT=example", "")
		assert.NoError(t, err)
		assert.Equal(t, "EXECUTION_PROJECT=example", got)
	})

	t.Run("sets WINDOW_PRESET when jobConfig is empty", func(t *testing.T) {
		got, err := mergePresetIntoJobConfig("", "yesterday")
		assert.NoError(t, err)
		assert.Equal(t, "WINDOW_PRESET=yesterday", got)
	})

	t.Run("appends WINDOW_PRESET to existing jobConfig", func(t *testing.T) {
		got, err := mergePresetIntoJobConfig("EXECUTION_PROJECT=example", "yesterday")
		assert.NoError(t, err)
		assert.Equal(t, "EXECUTION_PROJECT=example,WINDOW_PRESET=yesterday", got)
	})

	t.Run("returns error when both --preset and WINDOW_PRESET in --job-config are specified", func(t *testing.T) {
		_, err := mergePresetIntoJobConfig("EXECUTION_PROJECT=example,window_preset=today", "yesterday")
		assert.ErrorContains(t, err, "cannot specify both --preset and WINDOW_PRESET")
	})

	t.Run("returns error for whitespace or malformed preset", func(t *testing.T) {
		_, err := mergePresetIntoJobConfig("", "   ")
		assert.Error(t, err)

		_, err = mergePresetIntoJobConfig("", "a,b")
		assert.Error(t, err)

		_, err = mergePresetIntoJobConfig("", "a=b")
		assert.Error(t, err)
	})
}
