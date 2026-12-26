// Source: TSBS, github.com/timescale/tsbs at commit
// 8323e59c74027b108f4ad5ec5d3e498b0101a02e (the cpu-only simulator:
// pkg/data/usecases/devops/cpu_only_generate_data.go,
// common_generate_data.go, pkg/data/usecases/common/distribution.go and
// measurement.go), and the RedisTimeSeries fork github.com/RedisTimeSeries/tsbs
// at commit 1af2981f8f0c7882885055968ab71aa06cd9e886 (branch
// redistimeseries-devops, pkg/targets/redistimeseries/serializer.go).
// Licence: MIT, Copyright (c) 2017-2021 Timescale, Inc. and (c) 2016
// InfluxData; the full text is LICENSE-tsbs.txt in this directory.
// Modified by NilDB: the simulator is reduced to one measurement with
// rows of ten int64 fields and draws from a seeded *rand.Rand; the
// serializer writes from that row type; the document writer emits the
// per-event document of TSBS pull request #173 as Extended JSON.

package main

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"os"
	"strconv"
	"time"
)

// genConfig is the dataset: scale hosts, one row per host every interval
// from start for duration, values from seed.
type genConfig struct {
	scale    int
	start    time.Time
	duration time.Duration
	interval time.Duration
	seed     int64
}

// epochs is the number of rows per host, duration / interval as TSBS
// computes it.
func (c genConfig) epochs() int64 {
	if c.interval <= 0 {
		return 0
	}
	return int64(c.duration / c.interval)
}

func (c genConfig) rows() int64    { return c.epochs() * int64(c.scale) }
func (c genConfig) samples() int64 { return c.rows() * numFields }
func (c genConfig) startMS() int64 { return c.start.UnixMilli() }
func (c genConfig) endMS() int64   { return c.start.Add(c.duration).UnixMilli() }

func (c genConfig) check() error {
	switch {
	case c.scale < 1:
		return fmt.Errorf("-scale must be at least 1")
	case c.interval < time.Millisecond || c.interval%time.Millisecond != 0:
		return fmt.Errorf("-interval must be a whole number of milliseconds")
	case c.duration < c.interval:
		return fmt.Errorf("-duration must be at least -interval")
	}
	return nil
}

// addGenFlags registers the dataset flags every workload that generates
// or queries the TSBS data shares.
func addGenFlags(fs *flag.FlagSet, c *genConfig) {
	fs.IntVar(&c.scale, "scale", 100, "hosts")
	fs.Func("start", "first timestamp, RFC 3339 (default 2016-01-01T00:00:00Z)", func(s string) error {
		t, err := time.Parse(time.RFC3339, s)
		c.start = t.UTC()
		return err
	})
	fs.DurationVar(&c.duration, "duration", 48*time.Hour, "time covered by the data")
	fs.DurationVar(&c.interval, "interval", 10*time.Second, "time between two rows of one host")
	fs.Int64Var(&c.seed, "seed", 1, "generator seed")
	c.start = tsbsStart
}

// tsbsStart is TSBS's default --timestamp-start.
var tsbsStart = time.Date(2016, 1, 1, 0, 0, 0, 0, time.UTC)

// row is one cpu point: ten fields of one host at one time.
type row struct {
	host int
	ts   int64 // Unix milliseconds
	vals [numFields]int64
}

// generator yields the rows of a genConfig in TSBS order: every host at
// the first time, then every host at the next, and so on. Hosts are not
// ticked before the first row, so the first row of a host holds its
// starting values, as in CPUOnlySimulator.Next. Draws come from one
// rand.Rand seeded with cfg.seed in TSBS's order: host by host at
// creation, then ten N(0, 1) steps per host per tick. This is the order a
// TSBS build that honours rand.Seed draws in; the output has not been
// compared with such a build.
type generator struct {
	cfg    genConfig
	rnd    *rand.Rand
	hosts  []host
	epoch  int64
	next   int
	t0, dt int64
}

func newGenerator(c genConfig) *generator {
	g := &generator{cfg: c, rnd: rand.New(rand.NewSource(c.seed)), t0: c.startMS(), dt: c.interval.Milliseconds()}
	g.hosts = make([]host, c.scale)
	for i := range g.hosts {
		g.hosts[i] = newHost(g.rnd, i)
	}
	return g
}

// Next fills r with the next row and reports whether there was one.
func (g *generator) Next(r *row) bool {
	if g.next == len(g.hosts) {
		if g.epoch+1 >= g.cfg.epochs() {
			return false
		}
		g.epoch++
		g.next = 0
		for i := range g.hosts {
			g.hosts[i].tick(g.rnd)
		}
	}
	if g.epoch >= g.cfg.epochs() {
		return false
	}
	h := &g.hosts[g.next]
	r.host = g.next
	r.ts = g.t0 + g.epoch*g.dt
	for f, v := range h.state {
		r.vals[f] = int64(v) // ToPointAllInt64
	}
	g.next++
	return true
}

// point is the part of a TSBS data.Point the fork's serializer reads.
type point struct {
	tagKeys, tagVals     []string
	fieldKeys, fieldVals []string
	tsMS                 int64
}

// forkSerializer is the 2022 fork's Serializer: for a point it writes
// "<slot> TS.CREATE <key> LABELS <tags> measurement cpu fieldname <field>"
// once per series, then one "<slot> TS.MADD <key> <ts> <v> ..." line with
// every field. <slot> is the cluster slot of the hostname, the first tag.
type forkSerializer struct {
	created map[string]bool
}

func (s *forkSerializer) appendPoint(b []byte, p *point) []byte {
	if s.created == nil {
		s.created = map[string]bool{}
	}
	hostname := p.tagVals[0]
	slot := strconv.Itoa(clusterSlot(hostname))
	for _, field := range p.fieldKeys {
		if s.created[hostname+field] {
			continue
		}
		s.created[hostname+field] = true
		b = append(b, slot...)
		b = append(b, " TS.CREATE "...)
		b = append(b, seriesKey(hostname, field)...)
		b = append(b, " LABELS"...)
		for i, k := range p.tagKeys {
			b = append(b, ' ')
			b = append(b, k...)
			b = append(b, ' ')
			b = append(b, p.tagVals[i]...)
		}
		b = append(b, " measurement "+measurement+" fieldname "...)
		b = append(b, field...)
		b = append(b, '\n')
	}
	b = append(b, slot...)
	b = append(b, " TS.MADD "...)
	for i, field := range p.fieldKeys {
		if i > 0 {
			b = append(b, ' ')
		}
		b = append(b, seriesKey(hostname, field)...)
		b = append(b, ' ')
		b = strconv.AppendInt(b, p.tsMS, 10)
		b = append(b, ' ')
		b = append(b, p.fieldVals[i]...)
	}
	return append(b, '\n')
}

// rowPoint turns a generated row into the point the serializer reads.
func (g *generator) rowPoint(r *row) *point {
	h := &g.hosts[r.host]
	p := &point{tagKeys: tagKeys[:], tagVals: h.tags[:], fieldKeys: fieldNames[:], tsMS: r.ts}
	p.fieldVals = make([]string, numFields)
	for f, v := range r.vals {
		p.fieldVals[f] = strconv.FormatInt(v, 10)
	}
	return p
}

// appendDoc writes the per-event document of TSBS pull request #173
// (cmd/tsbs_load_mongo/document_per_loader.go with ordered fields):
// {measurement, time, the ten fields as doubles, tags: {...}}, as relaxed
// Extended JSON that DOC.INSERT parses.
func appendDoc(b []byte, h *host, r *row) []byte {
	b = append(b, `{"measurement":"`+measurement+`","time":{"$date":{"$numberLong":"`...)
	b = strconv.AppendInt(b, r.ts, 10)
	b = append(b, `"}}`...)
	for f, v := range r.vals {
		b = append(b, `,"`...)
		b = append(b, fieldNames[f]...)
		b = append(b, `":`...)
		b = strconv.AppendInt(b, v, 10)
		b = append(b, ".0"...)
	}
	b = append(b, `,"tags":{`...)
	for i, k := range tagKeys {
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, '"')
		b = append(b, k...)
		b = append(b, `":`...)
		b = appendJSONString(b, h.tags[i])
	}
	return append(b, "}}"...)
}

func appendJSONString(b []byte, s string) []byte {
	b = append(b, '"')
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '"' || c == '\\':
			b = append(b, '\\', c)
		case c < 0x20:
			b = append(b, fmt.Sprintf(`\u%04x`, c)...)
		default:
			b = append(b, c)
		}
	}
	return append(b, '"')
}

// cmdGen is "tsbench gen": it writes the dataset as the fork's data file
// (-format ts, which the fork's tsbs_load_redistimeseries reads) or as
// one PR #173 document per line (-format doc).
func cmdGen(args []string) error {
	fs := flag.NewFlagSet("gen", flag.ExitOnError)
	var c genConfig
	addGenFlags(fs, &c)
	format := fs.String("format", "ts", "ts: the RedisTimeSeries fork's data file; doc: one document per line")
	out := fs.String("out", "", "output file; standard output when empty")
	fs.Parse(args)
	if err := c.check(); err != nil {
		return err
	}
	w := io.Writer(os.Stdout)
	if *out != "" {
		f, err := os.Create(*out)
		if err != nil {
			return err
		}
		defer f.Close()
		w = f
	}
	n, err := writeData(w, c, *format)
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "tsbench gen: %d rows, %d samples, %d hosts\n", n, n*numFields, c.scale)
	return nil
}

// writeData writes every row of c in format and returns the row count.
func writeData(w io.Writer, c genConfig, format string) (int64, error) {
	if format != "ts" && format != "doc" {
		return 0, fmt.Errorf("-format must be ts or doc")
	}
	bw := bufio.NewWriterSize(w, 1<<20)
	g := newGenerator(c)
	var s forkSerializer
	var r row
	var n int64
	var b []byte
	for g.Next(&r) {
		b = b[:0]
		if format == "ts" {
			b = s.appendPoint(b, g.rowPoint(&r))
		} else {
			b = append(appendDoc(b, &g.hosts[r.host], &r), '\n')
		}
		if _, err := bw.Write(b); err != nil {
			return n, err
		}
		n++
	}
	return n, bw.Flush()
}
