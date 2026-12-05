package sqliteconn

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPageCacheBytesReturnsZeroOnTurso(t *testing.T) {
	current, peak := PageCacheBytes()
	require.Zero(t, current)
	require.Zero(t, peak)
}
