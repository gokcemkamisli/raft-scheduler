package certs

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"time"
)

const (
	authorityKeyFile = "ca.key"
	day              = 24 * time.Hour
)

// Create makes a certificate for a year: for a member if it names hosts, else for a client. The
// authority is a directory too, and gets a key of its own if it has none.
func Create(authority, dir string, hosts ...string) error {
	signer, err := openAuthority(authority)
	if err != nil {
		return err
	}
	certificate := &x509.Certificate{
		Subject:     pkix.Name{CommonName: "client"},
		NotAfter:    time.Now().Add(365 * day),
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	if len(hosts) > 0 {
		certificate.Subject.CommonName = hosts[0]
		certificate.ExtKeyUsage = append(certificate.ExtKeyUsage, x509.ExtKeyUsageServerAuth)
	}
	for _, h := range hosts {
		if ip := net.ParseIP(h); ip != nil {
			certificate.IPAddresses = append(certificate.IPAddresses, ip)
		} else {
			certificate.DNSNames = append(certificate.DNSNames, h)
		}
	}
	key, err := newKey()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	return errors.Join(
		write(filepath.Join(dir, authorityFile), os.O_TRUNC, "CERTIFICATE", signer.Certificate[0]),
		writeKey(filepath.Join(dir, keyFile), os.O_TRUNC, key),
		sign(filepath.Join(dir, certificateFile), os.O_TRUNC, certificate, signer.Leaf, key, signer.PrivateKey))
}

func openAuthority(dir string) (tls.Certificate, error) {
	file, keyFile := filepath.Join(dir, authorityFile), filepath.Join(dir, authorityKeyFile)
	c, err := tls.LoadX509KeyPair(file, keyFile)
	if !errors.Is(err, fs.ErrNotExist) {
		return c, err
	}
	key, err := newKey()
	if err != nil {
		return c, err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return c, err
	}
	certificate := &x509.Certificate{
		Subject:               pkix.Name{CommonName: "raft-scheduler"},
		NotAfter:              time.Now().Add(3650 * day),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	// O_EXCL: if one file is left of an authority, nothing may replace it.
	if err := writeKey(keyFile, os.O_EXCL, key); err != nil {
		return c, err
	}
	if err := sign(file, os.O_EXCL, certificate, certificate, key, key); err != nil {
		return c, err
	}
	return tls.LoadX509KeyPair(file, keyFile)
}

func newKey() (*ecdsa.PrivateKey, error) { return ecdsa.GenerateKey(elliptic.P256(), rand.Reader) }

func sign(file string, flag int, certificate, parent *x509.Certificate, key *ecdsa.PrivateKey, signer crypto.PrivateKey) error {
	certificate.NotBefore = time.Now().Add(-time.Hour) // The clock of a member may be behind.
	der, err := x509.CreateCertificate(rand.Reader, certificate, parent, key.Public(), signer)
	if err != nil {
		return err
	}
	return write(file, flag, "CERTIFICATE", der)
}

func writeKey(file string, flag int, key *ecdsa.PrivateKey) error {
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return err
	}
	return write(file, flag, "PRIVATE KEY", der)
}

func write(file string, flag int, kind string, der []byte) error {
	f, err := os.OpenFile(file, os.O_CREATE|os.O_WRONLY|flag, 0o600)
	if err != nil {
		return err
	}
	return errors.Join(pem.Encode(f, &pem.Block{Type: kind, Bytes: der}), f.Close())
}
