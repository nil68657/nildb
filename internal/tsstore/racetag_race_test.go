//go:build race

package tsstore

// raceEnabled shrinks the heaviest tests, which assume a build without the
// race detector.
const raceEnabled = true
