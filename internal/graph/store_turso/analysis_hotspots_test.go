package store_turso

import (
	"bytes"
	"context"
	"crypto/sha256"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAnalysisHotspotCacheRequiresActiveGenerationViewAndRevision(t *testing.T) {
	store := openAnalysisViewGenStore(t)
	store.AddNode(viewRevisionNode("seed"))
	base := store.ViewScopedAnalysis()
	otherView := store.AtGeneration(5).ViewScopedAnalysis()
	revision := base.AnalysisMutationRevision()
	require.Positive(t, revision)
	generation := buildMinimalAnalysisGeneration(t, base, "base", 0, false)
	ctx := t.Context()
	emptyRanking := []byte("null")
	checksum := sha256.Sum256(emptyRanking)
	want := append(checksum[:], emptyRanking...)

	require.NoError(t, base.SaveAnalysisHotspots(ctx, revision, generation, want))
	found, err := base.LoadAnalysisHotspots(ctx, generation)
	require.NoError(t, err)
	require.Nil(t, found, "a building generation cannot expose an optional ranking")
	requireAnalysisAccepted(t)(base.ActivateAnalysisGeneration(revision, generation))
	found, err = base.LoadAnalysisHotspots(ctx, generation)
	require.NoError(t, err)
	require.Nil(t, found, "activation must not expose an optional blob written while building")

	require.NoError(t, base.SaveAnalysisHotspots(ctx, revision-1, generation, []byte("stale revision")))
	require.NoError(t, otherView.SaveAnalysisHotspots(ctx, otherView.AnalysisMutationRevision(), generation, []byte("wrong view")))
	found, err = base.LoadAnalysisHotspots(ctx, generation)
	require.NoError(t, err)
	require.Nil(t, found, "wrong-revision and wrong-view writes must be refused")

	require.NoError(t, base.SaveAnalysisHotspots(ctx, revision, generation, want))
	found, err = base.LoadAnalysisHotspots(ctx, generation)
	require.NoError(t, err)
	require.Equal(t, want, found)
	found, err = otherView.LoadAnalysisHotspots(ctx, generation)
	require.NoError(t, err)
	require.Nil(t, found, "another view must not read the ranking")

	// TEXT length counts characters, so a TEXT row cannot establish the byte
	// cap. Bind valid text directly: Turso's BLOB-to-TEXT cast decodes UTF-8.
	textPayload := "hotspot résumé"
	_, err = store.writerDB.ExecContext(ctx, `UPDATE analysis_blobs SET payload = ? WHERE generation_id = ? AND component = ?`, textPayload, generation, analysisHotspotsComponent)
	require.NoError(t, err)
	var storageClass, encoded string
	err = store.db.QueryRowContext(ctx, `SELECT typeof(payload), payload FROM analysis_blobs WHERE generation_id = ? AND component = ?`, generation, analysisHotspotsComponent).Scan(&storageClass, &encoded)
	require.NoError(t, err)
	require.Equal(t, "text", storageClass)
	require.Equal(t, textPayload, encoded)
	found, err = base.LoadAnalysisHotspots(ctx, generation)
	require.NoError(t, err)
	require.Nil(t, found, "the encoded bytes must come from BLOB storage")

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = base.LoadAnalysisHotspots(canceled, generation)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, base.SaveAnalysisHotspots(canceled, revision, generation, want), context.Canceled)

	oversized := bytes.Repeat([]byte{1}, MaxAnalysisHotspotsBytes+1)
	require.Error(t, base.SaveAnalysisHotspots(ctx, revision, generation, oversized))
	_, err = store.writerDB.ExecContext(ctx, `UPDATE analysis_blobs SET payload = ? WHERE generation_id = ? AND component = ?`, oversized, generation, analysisHotspotsComponent)
	require.NoError(t, err)
	found, err = base.LoadAnalysisHotspots(ctx, generation)
	require.NoError(t, err)
	require.Nil(t, found, "an oversized row is ignored on read")
	header, ready, err := base.LoadActiveAnalysisHeader(77)
	require.NoError(t, err)
	require.True(t, ready)
	require.Equal(t, generation, header.GenerationID)

	require.NoError(t, base.SaveAnalysisHotspots(ctx, revision, generation, want))
	store.AddNode(viewRevisionNode("edit"))
	found, err = base.LoadAnalysisHotspots(ctx, generation)
	require.NoError(t, err)
	require.Nil(t, found, "a payload mutation invalidates the optional ranking")
}
