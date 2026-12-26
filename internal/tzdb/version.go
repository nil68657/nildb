package tzdb

// Version is the IANA release of the embedded database. make tzdb-update
// rewrites it and zipSHA256 from the zip in $(go env GOROOT)/lib/time.
const Version = "2026c"

// zipSHA256 is the SHA-256 of zoneinfo.zip, checked by TestZipChecksum.
const zipSHA256 = "b2d18a7c8fa8142097a48c99609fb3c92db5ee98bc740294e57eab8ae9f94779"
