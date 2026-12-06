package embedding

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/require"
)

func TestAPIProvider_OpenAIBoundsBatchSize(t *testing.T) {
	texts := make([]string, 65)
	for i := range texts {
		texts[i] = strconv.Itoa(i)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req openAIRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Input) == 0 || len(req.Input) > 32 {
			http.Error(w, "input must contain 1 to 32 strings", http.StatusBadRequest)
			return
		}
		data := make([]openAIEmbedding, len(req.Input))
		for i, input := range req.Input {
			n, err := strconv.Atoi(input)
			if err != nil {
				http.Error(w, "unexpected input", http.StatusBadRequest)
				return
			}
			data[len(data)-1-i] = openAIEmbedding{Index: i, Embedding: []float32{float32(n)}}
		}
		if err := json.NewEncoder(w).Encode(openAIResponse{Data: data, Usage: openAIUsage{TotalTokens: 1}}); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(srv.Close)

	provider := NewAPIProvider(srv.URL, "embeddinggemma-300m")
	vecs, err := provider.EmbedBatch(t.Context(), texts)
	require.NoError(t, err)
	require.Len(t, vecs, len(texts))
	for i, vec := range vecs {
		require.Equal(t, []float32{float32(i)}, vec)
	}
	require.EqualValues(t, 3, provider.TokensUsed())
}

func TestAPIProvider_OpenAIRecoversFromSmallerEndpointTokenLimit(t *testing.T) {
	var rejected atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req openAIRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		for _, input := range req.Input {
			if len(input) > 1900 {
				rejected.Add(1)
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":{"message":"Input exceeds 1900 tokens"}}`))
				return
			}
		}
		data := make([]openAIEmbedding, len(req.Input))
		for i, input := range req.Input {
			if !utf8.ValidString(input) || strings.ContainsRune(input, utf8.RuneError) {
				http.Error(w, "damaged input", http.StatusBadRequest)
				return
			}
			data[len(data)-1-i] = openAIEmbedding{Index: i, Embedding: []float32{float32(len(input))}}
		}
		if err := json.NewEncoder(w).Encode(openAIResponse{Data: data}); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(srv.Close)

	provider := NewAPIProvider(srv.URL, "embeddinggemma-300m")
	texts := []string{"short", strings.Repeat("界", 1000)}
	for range 2 {
		vecs, err := provider.EmbedBatch(t.Context(), texts)
		require.NoError(t, err)
		require.Equal(t, [][]float32{{5}, {1836}}, vecs)
	}
	require.EqualValues(t, 1, rejected.Load())
}
