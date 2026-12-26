package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"
)

// homebrewSQLite is the sqlite3 design section 8.16 prefers: Homebrew's
// keg-only build, which is 3.46 or later, where the miniconda one first
// on PATH here is 3.45.3 and answers NULL for %U, %V and %G.
const homebrewSQLite = "/opt/homebrew/opt/sqlite/bin/sqlite3"

// sqliteBin resolves -sqlite-bin: the flag when set, else the Homebrew
// build when present, else sqlite3 on PATH.
func sqliteBin(flag string) string {
	if flag != "" {
		return flag
	}
	if _, err := os.Stat(homebrewSQLite); err == nil {
		return homebrewSQLite
	}
	return "sqlite3"
}

// sqliteVersion runs bin --version and returns its major and minor
// numbers.
func sqliteVersion(bin string) (major, minor int, err error) {
	out, err := exec.Command(bin, "--version").Output()
	if err != nil {
		return 0, 0, fmt.Errorf("%s --version: %w", bin, err)
	}
	if _, err := fmt.Sscanf(string(out), "%d.%d", &major, &minor); err != nil {
		return 0, 0, fmt.Errorf("%s --version printed %q", bin, bytes.TrimSpace(out))
	}
	return major, minor, nil
}

// weekReady reports whether bin computes %U, %V and %G, which arrived in
// SQLite 3.46.0 (L8 implication 13).
func weekReady(bin string) (bool, string) {
	major, minor, err := sqliteVersion(bin)
	if err != nil {
		return false, err.Error()
	}
	if major > 3 || major == 3 && minor >= 46 {
		return true, ""
	}
	return false, fmt.Sprintf("%s is SQLite %d.%d; questions tagged week need 3.46.0 or later", bin, major, minor)
}

// hasTag reports whether tags holds tag.
func hasTag(tags []string, tag string) bool {
	for _, t := range tags {
		if t == tag {
			return true
		}
	}
	return false
}

// sqliteQuery runs one statement on the SQLite copy in read-only and -safe
// mode, which turns off the dot-commands that reach the shell or other
// files, and returns the rows with values in column order.
func sqliteQuery(ctx context.Context, bin, path, sql string) ([][]any, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "-readonly", "-safe", "-bail", "-json", path)
	cmd.Stdin = strings.NewReader(sql + ";\n")
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	if msg := strings.TrimSpace(stderr.String()); msg != "" {
		return nil, errors.New(msg)
	}
	if err != nil {
		return nil, err
	}
	return parseRows(stdout.Bytes())
}
