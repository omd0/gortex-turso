package store_turso

import "context"

// SymbolFTSTokenize returns the deterministic indexed terms for each text
// using the package's native code-symbol tokenizer instead of SQLite FTS5.
func SymbolFTSTokenize(_ context.Context, texts []string) ([][]string, error) {
	if len(texts) == 0 {
		return nil, nil
	}
	out := make([][]string, len(texts))
	for i, text := range texts {
		out[i] = TokenizeSymbolTerms(text)
	}
	return out, nil
}
