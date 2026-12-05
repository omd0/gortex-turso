package store_turso

import (
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/zzet/gortex/internal/search"
	"github.com/zzet/gortex/internal/tursonative"
)

// BuildCodeSymbolTokens expands code identifiers into space-separated lowercase
// search tokens suitable for Turso's Tantivy FTS default tokenizer:
//   - Input:  "store_turso.OpenGraphDB"
//   - Output: "store sqlite open graph db store_turso opengraphdb"
//
// Delimiter/camelCase sub-tokens and whole lowercased identifier chunks are both
// preserved so exact compound lookups and partial token queries both match.
func BuildCodeSymbolTokens(raw string) string {
	raw = tursonative.ValidUTF8(raw)
	if strings.TrimSpace(raw) == "" {
		return ""
	}
	seen := make(map[string]struct{}, 16)
	var out []string
	add := func(tok string) {
		tok = strings.ToLower(strings.TrimSpace(tok))
		if tok == "" {
			return
		}
		if _, exists := seen[tok]; exists {
			return
		}
		seen[tok] = struct{}{}
		out = append(out, tok)
	}

	for _, tok := range search.Tokenize(raw) {
		add(tok)
	}
	// Preserve short/single-char tokens (e.g. a-b, v2) and compound delimiter segments.
	for _, tok := range search.TokenizeQuery(raw) {
		add(tok)
	}
	for _, part := range splitIdentifierChunks(raw) {
		add(part)
	}
	return strings.Join(out, " ")
}

// TokenizeSymbolTerms returns the deterministic lowercased sub-tokens indexed
// for a symbol string without invoking SQLite FTS5 virtual tables.
func TokenizeSymbolTerms(raw string) []string {
	joined := BuildCodeSymbolTokens(raw)
	if joined == "" {
		return nil
	}
	return strings.Fields(joined)
}

func splitIdentifierChunks(s string) []string {
	var chunks []string
	var cur strings.Builder
	flush := func() {
		if cur.Len() > 0 {
			chunks = append(chunks, cur.String())
			cur.Reset()
		}
	}
	for _, r := range s {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' {
			cur.WriteRune(unicode.ToLower(r))
		} else {
			flush()
		}
	}
	flush()
	// Also emit stripped-underscore lowercase forms (e.g. open_graph -> opengraph)
	// when a chunk contains underscores alongside multiple parts.
	extraStart := len(chunks)
	for i := 0; i < extraStart; i++ {
		if strings.ContainsRune(chunks[i], '_') {
			if stripped := strings.ReplaceAll(chunks[i], "_", ""); stripped != "" {
				chunks = append(chunks, stripped)
			}
		}
	}
	return chunks
}

// EscapeTantivyTerm escapes special Tantivy QueryParser characters so arbitrary
// code fragments cannot trigger parse errors or unintended boolean operators.
func EscapeTantivyTerm(term string) string {
	term = tursonative.ValidUTF8(term)
	if term == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(term) + 4)
	for _, r := range term {
		switch r {
		case '\\', '+', '-', '!', '(', ')', '{', '}', '[', ']', '^', '"', '~', '*', '?', ':', '/':
			b.WriteByte('\\')
		}
		b.WriteRune(r)
	}
	return b.String()
}

func extractFTSQueryTerms(raw string, normalize bool) []string {
	raw = tursonative.ValidUTF8(raw)
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	tokens := search.Tokenize(raw)
	if len(tokens) == 0 {
		tokens = search.TokenizeQuery(raw)
	}
	if len(tokens) == 0 {
		// Last-chance extraction of 1-char alphanumeric tokens (e.g. "a-b", "x").
		var cur strings.Builder
		for _, r := range raw {
			if unicode.IsLetter(r) || unicode.IsDigit(r) {
				cur.WriteRune(unicode.ToLower(r))
			} else if cur.Len() > 0 {
				tokens = append(tokens, cur.String())
				cur.Reset()
			}
		}
		if cur.Len() > 0 {
			tokens = append(tokens, cur.String())
		}
	}
	if normalize && len(tokens) > 0 {
		tokens = search.NormalizeFTSTokens(tokens)
	}
	seen := make(map[string]struct{}, len(tokens))
	out := make([]string, 0, len(tokens))
	for _, t := range tokens {
		t = strings.ToLower(strings.TrimSpace(t))
		if t == "" {
			continue
		}
		if _, exists := seen[t]; exists {
			continue
		}
		seen[t] = struct{}{}
		out = append(out, t)
	}
	return out
}

// BuildFTSQuery constructs a Tantivy-safe boosted query over (symbol_tokens,
// signature, body). All user input is sanitized and tokenized first; field boosts
// are only ever emitted from validated code terms, never raw user input.
func BuildFTSQuery(raw string) string {
	return buildSymbolFTSQuery(raw, true)
}

func buildSymbolFTSQuery(raw string, normalize bool) string {
	terms := extractFTSQueryTerms(raw, normalize)
	if len(terms) == 0 {
		return ""
	}
	clauses := make([]string, 0, len(terms)*3)
	for _, t := range terms {
		esc := EscapeTantivyTerm(t)
		if esc == "" {
			continue
		}
		clauses = append(clauses,
			"symbol_tokens:"+esc+"^5",
			"signature:"+esc+"^3",
			"body:"+esc,
		)
	}
	return strings.Join(clauses, " ")
}

// BuildContentFTSQuery constructs a Tantivy-safe query string for content_fts(body).
func BuildContentFTSQuery(raw string) string {
	terms := extractFTSQueryTerms(raw, false)
	if len(terms) == 0 {
		return ""
	}
	parts := make([]string, 0, len(terms))
	for _, t := range terms {
		if esc := EscapeTantivyTerm(t); esc != "" {
			parts = append(parts, esc)
		}
	}
	return strings.Join(parts, " ")
}

// SliceHighlightSnippet slices a compact context window around the first <mark>
// highlight tag produced by Turso's fts_highlight, stripping highlight tags so
// ContentHit.Snippet matches clean excerpt output.
func SliceHighlightSnippet(highlighted string, maxRunes int) string {
	if highlighted == "" {
		return ""
	}
	if maxRunes <= 0 {
		maxRunes = 160
	}
	const openTag = "<mark>"
	const closeTag = "</mark>"

	firstMark := strings.Index(highlighted, openTag)
	cleanFull := strings.ReplaceAll(strings.ReplaceAll(highlighted, openTag, ""), closeTag, "")
	if firstMark < 0 {
		runes := []rune(cleanFull)
		if len(runes) <= maxRunes {
			return cleanFull
		}
		return strings.TrimSpace(string(runes[:maxRunes])) + "…"
	}

	// Count runes before the first highlight in tag-free coordinates.
	beforeClean := strings.ReplaceAll(strings.ReplaceAll(highlighted[:firstMark], openTag, ""), closeTag, "")
	targetRune := utf8.RuneCountInString(beforeClean)
	runes := []rune(cleanFull)
	if len(runes) <= maxRunes {
		return cleanFull
	}

	start := targetRune - maxRunes/3
	if start < 0 {
		start = 0
	}
	end := start + maxRunes
	if end > len(runes) {
		end = len(runes)
		start = end - maxRunes
		if start < 0 {
			start = 0
		}
	}
	// Snap window edges to word boundaries when nearby.
	if start > 0 {
		for s := start; s < start+24 && s < targetRune; s++ {
			if unicode.IsSpace(runes[s]) {
				start = s + 1
				break
			}
		}
	}
	if end < len(runes) {
		for e := end; e > end-24 && e > start; e-- {
			if unicode.IsSpace(runes[e-1]) {
				end = e - 1
				break
			}
		}
	}

	snippet := strings.TrimSpace(string(runes[start:end]))
	if start > 0 {
		snippet = "…" + snippet
	}
	if end < len(runes) {
		snippet += "…"
	}
	return snippet
}
