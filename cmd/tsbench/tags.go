// Source: TSBS, github.com/timescale/tsbs at commit
// 8323e59c74027b108f4ad5ec5d3e498b0101a02e, files
// pkg/data/usecases/devops/host.go and pkg/data/usecases/devops/cpu.go.
// Licence: MIT, Copyright (c) 2017-2021 Timescale, Inc. and (c) 2016
// InfluxData; the full text is LICENSE-tsbs.txt in this directory.
// Modified by NilDB: the tag value lists, tag keys and cpu field names are
// kept; the Host type is reduced to its ten tag values, and newHost draws
// from a seeded *rand.Rand instead of the global source, in TSBS's order.
// clusterSlot and the series key name are NilDB code written from the
// Redis cluster specification and from the RedisTimeSeries fork's
// serializer (see gen.go).

package main

import (
	"math/rand"
	"strconv"
)

// Choices for the generated tag values, from host.go.
const (
	machineRackChoicesPerDatacenter = 100
	machineServiceChoices           = 20
	machineServiceVersionChoices    = 2
)

type region struct {
	name        string
	datacenters []string
}

var regions = []region{
	{"us-east-1", []string{"us-east-1a", "us-east-1b", "us-east-1c", "us-east-1e"}},
	{"us-west-1", []string{"us-west-1a", "us-west-1b"}},
	{"us-west-2", []string{"us-west-2a", "us-west-2b", "us-west-2c"}},
	{"eu-west-1", []string{"eu-west-1a", "eu-west-1b", "eu-west-1c"}},
	{"eu-central-1", []string{"eu-central-1a", "eu-central-1b"}},
	{"ap-southeast-1", []string{"ap-southeast-1a", "ap-southeast-1b"}},
	{"ap-southeast-2", []string{"ap-southeast-2a", "ap-southeast-2b"}},
	{"ap-northeast-1", []string{"ap-northeast-1a", "ap-northeast-1c"}},
	{"sa-east-1", []string{"sa-east-1a", "sa-east-1b", "sa-east-1c"}},
}

var (
	machineTeamChoices               = []string{"SF", "NYC", "LON", "CHI"}
	machineOSChoices                 = []string{"Ubuntu16.10", "Ubuntu16.04LTS", "Ubuntu15.10"}
	machineArchChoices               = []string{"x64", "x86"}
	machineServiceEnvironmentChoices = []string{"production", "staging", "test"}
)

const (
	numTags   = 10
	numFields = 10
	// measurement is the TSBS measurement name of the cpu-only use case.
	measurement = "cpu"
)

// tagKeys is MachineTagKeys of host.go, in the order every host lists its
// tags.
var tagKeys = [numTags]string{
	"hostname", "region", "datacenter", "rack", "os", "arch",
	"team", "service", "service_version", "service_environment",
}

// fieldNames are the cpu fields of cpu.go, in TSBS's order.
var fieldNames = [numFields]string{
	"usage_user", "usage_system", "usage_idle", "usage_nice", "usage_iowait",
	"usage_irq", "usage_softirq", "usage_steal", "usage_guest", "usage_guest_nice",
}

// host is one simulated machine: its ten tag values in tagKeys order and
// the state of its ten clamped random walks.
type host struct {
	tags  [numTags]string
	state [numFields]float64
	keys  [numFields]string // the TS.* key of each field
}

// newHost draws one host as NewHostCPUOnly does. TSBS first builds the cpu
// measurement, whose ten distributions each start at rand.Float64()*100,
// then draws the region and the remaining tags in the order the fields of
// its Host literal appear: datacenter, rack, arch, os, service,
// service_version, service_environment, team.
func newHost(r *rand.Rand, id int) host {
	var h host
	for f := range h.state {
		h.state[f] = r.Float64() * 100
	}
	reg := &regions[r.Intn(len(regions))]
	name := "host_" + strconv.Itoa(id)
	h.tags[0] = name
	h.tags[1] = reg.name
	h.tags[2] = reg.datacenters[r.Intn(len(reg.datacenters))]
	h.tags[3] = strconv.FormatInt(r.Int63n(machineRackChoicesPerDatacenter), 10)
	h.tags[5] = machineArchChoices[r.Intn(len(machineArchChoices))]
	h.tags[4] = machineOSChoices[r.Intn(len(machineOSChoices))]
	h.tags[7] = strconv.FormatInt(r.Int63n(machineServiceChoices), 10)
	h.tags[8] = strconv.FormatInt(r.Int63n(machineServiceVersionChoices), 10)
	h.tags[9] = machineServiceEnvironmentChoices[r.Intn(len(machineServiceEnvironmentChoices))]
	h.tags[6] = machineTeamChoices[r.Intn(len(machineTeamChoices))]
	for f := range h.keys {
		h.keys[f] = seriesKey(name, fieldNames[f])
	}
	return h
}

// tick advances every field one step: a N(0, 1) step, then the clamp to
// [0, 100] of ClampedRandomWalkDistribution.
func (h *host) tick(r *rand.Rand) {
	for f := range h.state {
		v := h.state[f] + r.NormFloat64()
		if v > 100 {
			v = 100
		}
		if v < 0 {
			v = 0
		}
		h.state[f] = v
	}
}

// seriesKey is the key the 2022 fork's serializer writes for one field of
// one host: {host_0}_cpu_usage_user. The braces make the hostname the
// cluster hash tag, so one host's ten keys share a slot.
func seriesKey(hostname, field string) string {
	return "{" + hostname + "}_" + measurement + "_" + field
}

// labelArgs returns the LABELS pairs the fork's TS.CREATE sends for one
// field of h: the ten tags, then measurement and fieldname, 12 pairs.
func (h *host) labelArgs(field int) []string {
	out := make([]string, 0, 2*(numTags+2))
	for i, k := range tagKeys {
		out = append(out, k, h.tags[i])
	}
	return append(out, "measurement", measurement, "fieldname", fieldNames[field])
}

// clusterSlot is the Redis cluster hash slot of key: CRC16 (XMODEM) of
// the key, or of the text between the first '{' and the next '}' when that
// text is not empty, modulo 16384. The fork writes it at the start of each
// data-file line (radix.ClusterSlot of the hostname).
func clusterSlot(key string) int {
	for i := 0; i < len(key); i++ {
		if key[i] != '{' {
			continue
		}
		for j := i + 1; j < len(key); j++ {
			if key[j] == '}' {
				if j > i+1 {
					key = key[i+1 : j]
				}
				break
			}
		}
		break
	}
	return int(crc16(key) & 16383)
}

// crc16 is CRC-16/XMODEM: polynomial 0x1021, initial value 0, no
// reflection, the variant the Redis cluster specification names.
func crc16(s string) uint16 {
	var crc uint16
	for i := 0; i < len(s); i++ {
		crc ^= uint16(s[i]) << 8
		for b := 0; b < 8; b++ {
			if crc&0x8000 != 0 {
				crc = crc<<1 ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}
	return crc
}
