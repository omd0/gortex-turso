package main

import (
	"database/sql"
	"errors"
	"fmt"
)

func checkGraphSearch(dsn string) error {
	db, err := sql.Open("turso", dsn)
	if err != nil {
		return err
	}
	for _, stmt := range []string{
		`CREATE TABLE symbols (
			id TEXT NOT NULL, repo TEXT NOT NULL, generation INTEGER NOT NULL,
			tokens TEXT NOT NULL, embedding BLOB NOT NULL,
			PRIMARY KEY (repo, generation, id)
		)`,
		`CREATE INDEX symbol_search ON symbols USING fts (tokens)`,
		`INSERT INTO symbols VALUES
			('mine', 'repo-a', 2, 'restore editor tab', vector32('[1,0,0]')),
			('stale', 'repo-a', 1, 'restore editor tab restore', vector32('[1,0,0]')),
			('foreign', 'repo-b', 2, 'restore editor tab restore', vector32('[1,0,0]')),
			('updated', 'repo-a', 2, 'restore editor tab', vector32('[0,1,0]')),
			('deleted', 'repo-a', 2, 'restore editor tab', vector32('[0,0,1]'))`,
		`UPDATE symbols SET tokens = 'save editor state' WHERE id = 'updated'`,
		`DELETE FROM symbols WHERE id = 'deleted'`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			return fmt.Errorf("execute %q: %w", stmt, errors.Join(err, db.Close()))
		}
	}
	if err := db.Close(); err != nil {
		return err
	}

	reopened, err := sql.Open("turso", dsn)
	if err != nil {
		return err
	}
	defer reopened.Close()

	const textQuery = `SELECT id FROM symbols
		WHERE fts_match(tokens, ?1) AND repo = ?2 AND generation = ?3
		ORDER BY fts_score(tokens, ?1) DESC, id`
	const vectorQuery = `SELECT id FROM symbols WHERE repo = ?2 AND generation = ?3
		ORDER BY vector_distance_cos(embedding, vector32(?1)), id LIMIT 1`
	for _, probe := range []struct {
		query string
		input string
		want  string
	}{
		{textQuery, `"restore editor tab"`, "mine"},
		{textQuery, `"save editor state"`, "updated"},
		{vectorQuery, `[1,0,0]`, "mine"},
	} {
		if err := checkSingleGraphHit(reopened, probe.query, probe.input, probe.want); err != nil {
			return err
		}
	}
	return nil
}

func checkSingleGraphHit(db *sql.DB, query, input, want string) error {
	rows, err := db.Query(query, input, "repo-a", 2)
	if err != nil {
		return err
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return err
		}
		return fmt.Errorf("query %q returned no results", input)
	}
	var id string
	if err := rows.Scan(&id); err != nil {
		return err
	}
	if id != want || rows.Next() {
		return fmt.Errorf("query %q did not return exactly %q (first hit: %q)", input, want, id)
	}
	return rows.Err()
}
