package main

import (
	"strings"
	"testing"

	"github.com/lightwebinc/bstore/internal/reader"
)

func TestOrgConfig(t *testing.T) {
	origin := strings.Repeat("ab", 36)
	good := OrgConfig{Hall: "lab_raufyxcggf", Origin: origin, Hosts: []string{"https://host-a.example", "https://host-b.example"}}
	if err := good.check(); err != nil {
		t.Fatal(err)
	}
	for name, o := range map[string]OrgConfig{
		"no hall":      {Origin: origin, Hosts: good.Hosts},
		"no hosts":     {Hall: good.Hall, Origin: origin},
		"short origin": {Hall: good.Hall, Origin: origin[:70], Hosts: good.Hosts},
		"bad hall":     {Hall: "Not A Hall!", Origin: origin, Hosts: good.Hosts},
	} {
		if err := o.check(); err == nil {
			t.Errorf("%s: taken", name)
		}
	}
	var id [32]byte
	id[0], id[31] = 0xab, 0x01
	if p := WritePermission(id); p != "bstore/write/ab"+strings.Repeat("00", 30)+"01" {
		t.Fatalf("permission %s", p)
	}
	// A home with no organization asks nothing.
	h := &home{cfg: &Config{}}
	if d, err := h.writerDecider(reader.Chain{}); d != nil || err != nil {
		t.Fatal("a home with no org has a decider")
	}
}
