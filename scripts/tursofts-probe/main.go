// Command tursofts-probe checks native Turso full-text search against a
// source-built libturso_sync_sdk_kit.so. Run it with LD_LIBRARY_PATH set to
// the directory holding that shared library and TMPDIR on a filesystem with
// free space; see ../check-turso-native-fts.sh.
package main

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"

	turso_libs "github.com/tursodatabase/turso-go-platform-libs"
	turso "turso.tech/database/tursogo"
)

func main() {
	dir, err := os.MkdirTemp("", "gortex-turso-fts")
	if err != nil {
		fail("creating scratch dir: %v", err)
	}
	defer os.RemoveAll(dir)

	turso.InitLibrary(turso_libs.LoadTursoLibraryConfig{
		LoadStrategy: turso_libs.SystemLibraryLoadStrategy,
	})

	dsn := filepath.Join(dir, "fts.db") + "?experimental=index_method"
	db, err := sql.Open("turso", dsn)
	if err != nil {
		fail("opening turso database: %v", err)
	}
	defer db.Close()
	if err := db.Ping(); err != nil {
		fail("pinging turso database: %v", err)
	}

	for _, stmt := range []string{
		"CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT, body TEXT)",
		"CREATE INDEX docs_fts ON docs USING fts (title, body)",
		`INSERT INTO docs (id, title, body) VALUES
			(1, 'database systems', 'An introduction to database systems and architecture'),
			(2, 'performance tuning', 'How to optimize database performance'),
			(3, 'cooking recipes', 'A collection of recipes for healthy meals'),
			(4, 'database indexing', 'Full-text search indexing techniques for databases'),
			(5, 'travel guide', 'Exploring the mountains and rivers of Europe')`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			fail("exec %q: %v", stmt, err)
		}
	}

	ids, err := matchIDs(db, "database")
	if err != nil {
		fail("match query: %v", err)
	}
	want := []int{1, 2, 4}
	if fmt.Sprint(ids) != fmt.Sprint(want) {
		fail("match 'database': got %v, want %v", ids, want)
	}

	ids, err = matchIDs(db, "quantum")
	if err != nil {
		fail("no-match query: %v", err)
	}
	if len(ids) != 0 {
		fail("match 'quantum': got %v, want no rows", ids)
	}

	fmt.Println("PASS: turso native FTS (Tantivy) match and no-match queries")
	if err := checkGraphSearch(filepath.Join(dir, "graph.turso") + "?experimental=index_method"); err != nil {
		fail("graph search: %v", err)
	}
	fmt.Println("PASS: scoped graph text and vector search after reopen")
}

func matchIDs(db *sql.DB, query string) ([]int, error) {
	rows, err := db.Query("SELECT id, title FROM docs WHERE (title, body) MATCH ? ORDER BY id", query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []int
	for rows.Next() {
		var id int
		var title string
		if err := rows.Scan(&id, &title); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "FAIL: "+format+"\n", args...)
	os.Exit(1)
}
