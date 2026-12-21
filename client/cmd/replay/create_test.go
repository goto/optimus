package replay_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/goto/optimus/client/cmd/replay"
)

func TestMergePresetIntoJobConfig(t *testing.T) {
	t.Run("returns original jobConfig when preset is empty", func(t *testing.T) {
		got, err := replay.MergePresetIntoJobConfig("EXECUTION_PROJECT=example", "")
		assert.NoError(t, err)
		assert.Equal(t, "EXECUTION_PROJECT=example", got)
	})

	t.Run("sets WINDOW_PRESET when jobConfig is empty", func(t *testing.T) {
		got, err := replay.MergePresetIntoJobConfig("", "yesterday")
		assert.NoError(t, err)
		assert.Equal(t, "WINDOW_PRESET=yesterday", got)
	})

	t.Run("appends WINDOW_PRESET to existing jobConfig", func(t *testing.T) {
		got, err := replay.MergePresetIntoJobConfig("EXECUTION_PROJECT=example", "yesterday")
		assert.NoError(t, err)
		assert.Equal(t, "EXECUTION_PROJECT=example,WINDOW_PRESET=yesterday", got)
	})

	t.Run("returns error when both --preset and WINDOW_PRESET in --job-config are specified", func(t *testing.T) {
		_, err := replay.MergePresetIntoJobConfig("EXECUTION_PROJECT=example,window_preset=today", "yesterday")
		assert.ErrorContains(t, err, "cannot specify both --preset and WINDOW_PRESET")
	})

	t.Run("returns error for whitespace or malformed preset", func(t *testing.T) {
		_, err := replay.MergePresetIntoJobConfig("", "   ")
		assert.Error(t, err)

		_, err = replay.MergePresetIntoJobConfig("", "a,b")
		assert.Error(t, err)

		_, err = replay.MergePresetIntoJobConfig("", "a=b")
		assert.Error(t, err)
	})
}
