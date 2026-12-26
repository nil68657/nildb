package main

import (
	"bytes"
	"math/rand"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func smallGen(scale int, d time.Duration, seed int64) genConfig {
	return genConfig{scale: scale, start: tsbsStart, duration: d, interval: 10 * time.Second, seed: seed}
}

func allRows(c genConfig) []row {
	g := newGenerator(c)
	var out []row
	var r row
	for g.Next(&r) {
		out = append(out, r)
	}
	return out
}

func TestGeneratorDeterministic(t *testing.T) {
	c := smallGen(5, 30*time.Minute, 1)
	a, b := allRows(c), allRows(c)
	if !reflect.DeepEqual(a, b) {
		t.Fatal("two runs with seed 1 differ")
	}
	if !reflect.DeepEqual(newGenerator(c).hosts, newGenerator(c).hosts) {
		t.Fatal("two runs with seed 1 give different hosts")
	}
	c.seed = 2
	if reflect.DeepEqual(a, allRows(c)) {
		t.Fatal("seeds 1 and 2 give the same rows")
	}
}

// TestHostHour: one host over one hour at 10 s gives 360 rows of 10
// fields, 10,000 ms apart from the start.
func TestHostHour(t *testing.T) {
	c := smallGen(1, time.Hour, 1)
	rows := allRows(c)
	if len(rows) != 360 || c.rows() != 360 || c.samples() != 3600 {
		t.Fatalf("%d rows (config says %d), want 360", len(rows), c.rows())
	}
	for i, r := range rows {
		if r.host != 0 || r.ts != tsbsStart.UnixMilli()+int64(i)*10_000 {
			t.Fatalf("row %d: host %d at %d", i, r.host, r.ts)
		}
		if len(r.vals) != 10 {
			t.Fatalf("row %d has %d fields", i, len(r.vals))
		}
	}
}

// TestRowsAreTimeMajor: every host at the first time, then every host at
// the next, as the cpu-only simulator emits them.
func TestRowsAreTimeMajor(t *testing.T) {
	rows := allRows(smallGen(4, time.Minute, 1))
	if len(rows) != 24 {
		t.Fatalf("%d rows, want 6 epochs x 4 hosts", len(rows))
	}
	for i, r := range rows {
		if r.host != i%4 || r.ts != tsbsStart.UnixMilli()+int64(i/4)*10_000 {
			t.Fatalf("row %d: host %d at %d", i, r.host, r.ts)
		}
	}
}

// TestTagsAndRanges checks the generated tag values against host.go's
// lists and the values against the [0, 100] clamp, and that each field
// moves like a walk with N(0, 1) steps.
func TestTagsAndRanges(t *testing.T) {
	c := smallGen(300, 6*time.Hour, 3)
	g := newGenerator(c)
	dcs := map[string]string{}
	for _, r := range regions {
		for _, d := range r.datacenters {
			dcs[d] = r.name
		}
	}
	inRange := func(s string, n int64) bool {
		v, err := strconv.ParseInt(s, 10, 64)
		return err == nil && v >= 0 && v < n
	}
	seenRegion := map[string]bool{}
	for i, h := range g.hosts {
		tg := h.tags
		switch {
		case tg[0] != "host_"+strconv.Itoa(i):
			t.Fatalf("host %d is named %s", i, tg[0])
		case dcs[tg[2]] != tg[1]:
			t.Fatalf("host %d: datacenter %s is not in region %s", i, tg[2], tg[1])
		case !inRange(tg[3], 100):
			t.Fatalf("host %d: rack %s", i, tg[3])
		case !contains(machineOSChoices, tg[4]), !contains(machineArchChoices, tg[5]), !contains(machineTeamChoices, tg[6]):
			t.Fatalf("host %d: os %s arch %s team %s", i, tg[4], tg[5], tg[6])
		case !inRange(tg[7], 20), !inRange(tg[8], 2):
			t.Fatalf("host %d: service %s version %s", i, tg[7], tg[8])
		case !contains(machineServiceEnvironmentChoices, tg[9]):
			t.Fatalf("host %d: environment %s", i, tg[9])
		}
		seenRegion[tg[1]] = true
	}
	if len(seenRegion) != len(regions) {
		t.Fatalf("300 hosts used %d of %d regions", len(seenRegion), len(regions))
	}
	var r row
	prev := map[int][numFields]float64{}
	var steps, sumSq float64
	for g.Next(&r) {
		for f, v := range r.vals {
			if v < 0 || v > 100 {
				t.Fatalf("host %d field %s = %d", r.host, fieldNames[f], v)
			}
		}
		h := g.hosts[r.host]
		if p, ok := prev[r.host]; ok {
			for f := range h.state {
				if p[f] > 1 && p[f] < 99 && h.state[f] > 1 && h.state[f] < 99 {
					d := h.state[f] - p[f]
					sumSq += d * d
					steps++
				}
			}
		}
		prev[r.host] = h.state
	}
	if v := sumSq / steps; v < 0.95 || v > 1.05 {
		t.Fatalf("step variance %.3f over %.0f unclamped steps, want about 1", v, steps)
	}
}

// TestDrawOrder replays host.go's draws by hand: ten starting values,
// then region, datacenter, rack, arch, os, service, service_version,
// service_environment and team, in the order of the Host literal.
func TestDrawOrder(t *testing.T) {
	r := rand.New(rand.NewSource(9))
	var state [numFields]float64
	for f := range state {
		state[f] = r.Float64() * 100
	}
	reg := regions[r.Intn(len(regions))]
	want := [numTags]string{"host_0", reg.name, reg.datacenters[r.Intn(len(reg.datacenters))],
		strconv.FormatInt(r.Int63n(100), 10), "", machineArchChoices[r.Intn(2)]}
	want[4] = machineOSChoices[r.Intn(3)]
	want[7] = strconv.FormatInt(r.Int63n(20), 10)
	want[8] = strconv.FormatInt(r.Int63n(2), 10)
	want[9] = machineServiceEnvironmentChoices[r.Intn(3)]
	want[6] = machineTeamChoices[r.Intn(4)]
	h := newHost(rand.New(rand.NewSource(9)), 0)
	if h.tags != want || h.state != state {
		t.Fatalf("newHost drew %v %v, want %v %v", h.tags, h.state, want, state)
	}
}

// TestForkSerializerGolden is the fork's serializer test
// (pkg/targets/redistimeseries/serializer_test.go at 1af2981f): the
// default test point of pkg/data/serialize/point_serializer_utils.go.
func TestForkSerializerGolden(t *testing.T) {
	p := &point{
		tagKeys:   []string{"hostname", "region", "datacenter"},
		tagVals:   []string{"host_0", "eu-west-1", "eu-west-1b"},
		fieldKeys: []string{"usage_guest_nice"},
		fieldVals: []string{strconv.FormatFloat(38.24311829, 'f', -1, 64)},
		tsMS:      time.Unix(1451606400, 0).Unix() * 1000,
	}
	const want = "7116 TS.CREATE {host_0}_cpu_usage_guest_nice LABELS hostname host_0 region eu-west-1 datacenter eu-west-1b measurement cpu fieldname usage_guest_nice\n" +
		"7116 TS.MADD {host_0}_cpu_usage_guest_nice 1451606400000 38.24311829\n"
	var s forkSerializer
	if got := string(s.appendPoint(nil, p)); got != want {
		t.Fatalf("got\n%s\nwant\n%s", got, want)
	}
	// A second point of the same series writes no TS.CREATE.
	if got := string(s.appendPoint(nil, p)); got != "7116 TS.MADD {host_0}_cpu_usage_guest_nice 1451606400000 38.24311829\n" {
		t.Fatalf("second point: %q", got)
	}
}

func TestClusterSlot(t *testing.T) {
	if got := crc16("123456789"); got != 0x31C3 {
		t.Fatalf("crc16 of the check string = %#x, want 0x31c3 (the Redis cluster specification's test vector)", got)
	}
	if got := clusterSlot("host_0"); got != 7116 {
		t.Fatalf("slot of host_0 = %d, want 7116 (the fork's golden)", got)
	}
	if clusterSlot("{host_0}_cpu_usage_user") != 7116 {
		t.Fatal("the hash tag of a series key does not select the hostname's slot")
	}
	if clusterSlot("{}host_0") == 7116 {
		t.Fatal("an empty hash tag must hash the whole key")
	}
}

// TestForkCommand: the 2022 loader's buildCommand, and the load path's
// own command for a generated row equals what the loader would send for
// the fork's data-file line of that row.
func TestForkCommand(t *testing.T) {
	args, n := forkCommand("7116 TS.CREATE {host_0}_cpu_usage_guest_nice LABELS hostname host_0 measurement cpu fieldname usage_guest_nice", "compressed")
	want := []string{"TS.CREATE", "{host_0}_cpu_usage_guest_nice", "compressed", "LABELS", "hostname", "host_0",
		"measurement", "cpu", "fieldname", "usage_guest_nice"}
	if !reflect.DeepEqual(args, want) || n != 0 {
		t.Fatalf("TS.CREATE: %q (%d samples)", args, n)
	}
	g := newGenerator(smallGen(3, time.Minute, 1))
	var s forkSerializer
	b := newCmdBuilder("ts", "", g.hosts)
	var r row
	for g.Next(&r) {
		lines := strings.Split(strings.TrimSuffix(string(s.appendPoint(nil, g.rowPoint(&r))), "\n"), "\n")
		madd := lines[len(lines)-1]
		got, samples := forkCommand(madd, "compressed")
		if samples != 10 {
			t.Fatalf("%q counts %d samples", madd, samples)
		}
		if mine := argsOf(b.madd([]row{r}, 0, numFields)); !reflect.DeepEqual(mine, got) {
			t.Fatalf("load builds %q\nthe fork's loader sends %q", mine, got)
		}
		for _, l := range lines[:len(lines)-1] {
			create, _ := forkCommand(l, "compressed")
			f := fieldOfKey(create[1])
			want := append([]string{"TS.CREATE", create[1], "compressed", "LABELS"}, g.hosts[r.host].labelArgs(indexOf(f))...)
			if !reflect.DeepEqual(create, want) {
				t.Fatalf("data-file TS.CREATE %q\ncreateKeys sends %q", create, want)
			}
		}
	}
}

func indexOf(field string) int {
	for i, f := range fieldNames {
		if f == field {
			return i
		}
	}
	return -1
}

// TestDocShape: PR #173's per-event document, {measurement, time, ten
// double fields, tags}, in that order, as DOC.INSERT parses it.
func TestDocShape(t *testing.T) {
	g := newGenerator(smallGen(2, 20*time.Second, 1))
	var r row
	g.Next(&r)
	var d bson.Raw
	if err := bson.UnmarshalExtJSON(appendDoc(nil, &g.hosts[r.host], &r), false, &d); err != nil {
		t.Fatal(err)
	}
	elems, _ := d.Elements()
	var keys []string
	for _, e := range elems {
		keys = append(keys, e.Key())
	}
	want := append(append([]string{"measurement", "time"}, fieldNames[:]...), "tags")
	if !reflect.DeepEqual(keys, want) {
		t.Fatalf("keys %v, want %v", keys, want)
	}
	if d.Lookup("measurement").StringValue() != "cpu" || d.Lookup("time").DateTime() != r.ts {
		t.Fatalf("document %v", d)
	}
	for f, name := range fieldNames {
		v := d.Lookup(name)
		if v.Type != bson.TypeDouble || v.Double() != float64(r.vals[f]) {
			t.Fatalf("%s = %v, want the double %d", name, v, r.vals[f])
		}
	}
	tags, _ := d.Lookup("tags").Document().Elements()
	if len(tags) != numTags {
		t.Fatalf("%d tags", len(tags))
	}
	for i, e := range tags {
		if e.Key() != tagKeys[i] || e.Value().StringValue() != g.hosts[r.host].tags[i] {
			t.Fatalf("tag %d is %s=%v", i, e.Key(), e.Value())
		}
	}
}

func TestWriteData(t *testing.T) {
	c := smallGen(3, time.Minute, 1)
	var b bytes.Buffer
	n, err := writeData(&b, c, "ts")
	if err != nil || n != 18 {
		t.Fatalf("%d rows, %v", n, err)
	}
	creates := strings.Count(b.String(), " TS.CREATE ")
	madds := strings.Count(b.String(), " TS.MADD ")
	if creates != 30 || madds != 18 {
		t.Fatalf("%d TS.CREATE and %d TS.MADD lines, want 30 and 18", creates, madds)
	}
	b.Reset()
	if n, err = writeData(&b, c, "doc"); err != nil || strings.Count(b.String(), "\n") != 18 {
		t.Fatalf("doc format: %d rows, %d lines, %v", n, strings.Count(b.String(), "\n"), err)
	}
	if _, err := writeData(&b, c, "csv"); err == nil {
		t.Fatal("an unknown format was accepted")
	}
}
