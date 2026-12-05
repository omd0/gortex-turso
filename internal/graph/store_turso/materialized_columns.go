package store_turso

import (
	"database/sql"
	"path"
	"strings"

	"github.com/zzet/gortex/internal/graph"
	"github.com/zzet/gortex/internal/tursonative"
)

const (
	nodeMaterializedColumns = `is_stub, file_dir`
	edgeMaterializedColumns = `is_unresolved, member_receiver, member_receiver_dir, from_repo, to_repo_unresolved`
)

func validNullString(ns sql.NullString) sql.NullString {
	if !ns.Valid {
		return ns
	}
	ns.String = tursonative.ValidUTF8(ns.String)
	return ns
}

// nodeIsStub reports 1 if id is a synthetic stub target (stdlib/builtin/external_call/module)
// and 0 otherwise, matching graph.IsStub for materialized storage in Turso.
func nodeIsStub(id string) int64 {
	if graph.IsStub(id) {
		return 1
	}
	return 0
}

// nodeFileDir returns the slash-normalized directory portion of filePath for
// materialized nodes.file_dir storage, returning NULL when filePath is empty.
func nodeFileDir(filePath string) sql.NullString {
	if filePath == "" {
		return sql.NullString{}
	}
	norm := strings.ReplaceAll(filePath, "\\", "/")
	lastSlash := strings.LastIndexByte(norm, '/')
	if lastSlash < 0 {
		return sql.NullString{String: ".", Valid: true}
	}
	trimmed := strings.TrimRight(norm[:lastSlash+1], "/")
	if trimmed == "" {
		trimmed = "/"
	} else {
		trimmed = path.Clean(trimmed)
	}
	return sql.NullString{String: tursonative.ValidUTF8(trimmed), Valid: true}
}

// edgeIsUnresolved reports 1 when toID is an unresolved marker target.
func edgeIsUnresolved(toID string) int64 {
	if graph.IsUnresolvedTarget(toID) {
		return 1
	}
	return 0
}

// edgeMemberReceiver extracts the Go member_of receiver type name and normalized
// file directory from toID (<file>::<receiver>), matching the former generated columns.
func edgeMemberReceiver(kind, toID string) (receiver, dir sql.NullString) {
	if kind != string(graph.EdgeMemberOf) {
		return sql.NullString{}, sql.NullString{}
	}
	idx := strings.LastIndex(toID, "::")
	if idx <= 0 || idx+2 >= len(toID) {
		return sql.NullString{}, sql.NullString{}
	}
	name := toID[idx+2:]
	if name == "" {
		return sql.NullString{}, sql.NullString{}
	}
	receiver = sql.NullString{String: tursonative.ValidUTF8(name), Valid: true}
	dir = nodeFileDir(toID[:idx])
	if !dir.Valid {
		dir = sql.NullString{String: ".", Valid: true}
	}
	return receiver, dir
}

// edgeFromRepo returns the repository prefix of an edge's source ID.
func edgeFromRepo(fromID string) string {
	return tursonative.ValidUTF8(graph.RepoPrefixOfID(fromID))
}

// edgeToRepoUnresolved returns the unresolved target's repo prefix when toID
// carries an unresolved marker, or NULL for resolved edges.
func edgeToRepoUnresolved(toID string) sql.NullString {
	if strings.HasPrefix(toID, graph.UnresolvedMarker) {
		return sql.NullString{String: "", Valid: true}
	}
	if idx := strings.Index(toID, "::"+graph.UnresolvedMarker); idx > 0 {
		return sql.NullString{String: tursonative.ValidUTF8(toID[:idx]), Valid: true}
	}
	return sql.NullString{}
}
