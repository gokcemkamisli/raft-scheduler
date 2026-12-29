package certs

import (
	"bytes"
	"crypto/tls"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func create(t *testing.T, authority string, hosts ...string) (dir string) {
	t.Helper()
	dir = filepath.Join(t.TempDir(), "certificate")
	if err := Create(authority, dir, hosts...); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestMemberNeedsACertificateThatTheOthersAccept(t *testing.T) {
	authority := filepath.Join(t.TempDir(), "authority")
	member := create(t, authority, "a.example", "10.0.0.1")
	foreign := create(t, filepath.Join(t.TempDir(), "other"), "a.example")
	if err := os.Rename(filepath.Join(create(t, authority), authorityFile), filepath.Join(foreign, authorityFile)); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct{ name, dir, address, problem string }{
		{"by name", member, "a.example:7000", ""},
		{"by IP address", member, "10.0.0.1:7000", ""},
		{"no TLS", "", "a.example:7000", ""},
		{"another host", member, "b.example:7000", "b.example"},
		{"of a client", create(t, authority), "a.example:7000", "for a client"},
		{"of another authority", foreign, "a.example:7000", "unknown authority"},
		{"missing", t.TempDir(), "a.example:7000", "no such file"},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := LoadMember(test.dir, test.address)
			if test.problem == "" && err != nil || test.problem != "" && (err == nil || !strings.Contains(err.Error(), test.problem)) {
				t.Errorf("got %v, want %q", err, test.problem)
			}
		})
	}
}

func TestCallerWithoutACertificateIsRefused(t *testing.T) {
	dir := create(t, filepath.Join(t.TempDir(), "authority"), "a.example")
	server, err := Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	config, err := directory(dir).read()
	if err != nil {
		t.Fatal(err)
	}
	here, there := net.Pipe()
	caller := tls.Client(there, &tls.Config{RootCAs: config.RootCAs, ServerName: "a.example", NextProtos: []string{"h2"}})
	go io.Copy(io.Discard, caller) //nolint:errcheck // the server decides
	if _, _, err := server.ServerHandshake(here); err == nil || !strings.Contains(err.Error(), "didn't provide a certificate") {
		t.Errorf("got %v", err)
	}
}

func TestKeyOfAnAuthorityIsNeverReplaced(t *testing.T) {
	authority := filepath.Join(t.TempDir(), "authority")
	create(t, authority)
	key := filepath.Join(authority, authorityKeyFile)
	before, err := os.ReadFile(key)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(authority, authorityFile)); err != nil {
		t.Fatal(err)
	}
	if err := Create(authority, t.TempDir()); err == nil {
		t.Error("an authority without its certificate was replaced")
	}
	if after, err := os.ReadFile(key); err != nil || !bytes.Equal(before, after) {
		t.Errorf("the key has changed: %v", err)
	}
}
