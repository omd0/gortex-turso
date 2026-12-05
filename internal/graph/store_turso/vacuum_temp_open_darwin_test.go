//go:build darwin

package store_turso

func vacuumOpenIsAnonymous(int32) bool { return false }
