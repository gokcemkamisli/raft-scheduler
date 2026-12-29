// Package certs secures connections with the certificates in a directory. Its files are ca.crt, tls.crt
// and tls.key, the names that cert-manager uses in a Kubernetes secret.
package certs

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"

	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/peer"
)

const (
	authorityFile   = "ca.crt"
	certificateFile = "tls.crt"
	keyFile         = "tls.key"
)

// Load returns the credentials in a directory, or those of plain connections for "".
func Load(dir string) (credentials.TransportCredentials, error) {
	if dir == "" {
		return insecure.NewCredentials(), nil
	}
	if _, err := directory(dir).read(); err != nil {
		return nil, err
	}
	return directory(dir), nil
}

// LoadMember refuses a certificate that the other members would refuse. To them, a member that
// starts with it would only look dead.
func LoadMember(dir, address string) (credentials.TransportCredentials, error) {
	c, err := Load(dir)
	if dir == "" || err != nil {
		return c, err
	}
	if err := directory(dir).checkMember(address); err != nil {
		return nil, fmt.Errorf("the certificate in %s does not suit a member at %s: %w", dir, address, err)
	}
	return c, nil
}

// FromMember reports whether a request came over a connection with the certificate of a member.
func FromMember(ctx context.Context) bool {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return false
	}
	info, ok := p.AuthInfo.(credentials.TLSInfo)
	return ok && len(info.State.VerifiedChains) > 0 && ofMember(info.State.VerifiedChains[0][0])
}

// ofMember uses what TLS clients check too, so a client cannot pose as a member.
func ofMember(c *x509.Certificate) bool {
	return slices.Contains(c.ExtKeyUsage, x509.ExtKeyUsageServerAuth)
}

// directory reads its files for each connection, so a renewed certificate needs no restart.
type directory string

func (d directory) read() (*tls.Config, error) {
	file := func(name string) string { return filepath.Join(string(d), name) }
	pem, err := os.ReadFile(file(authorityFile))
	if err != nil {
		return nil, err
	}
	authorities := x509.NewCertPool()
	if !authorities.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("%s has no certificate", file(authorityFile))
	}
	own, err := tls.LoadX509KeyPair(file(certificateFile), file(keyFile))
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{own},
		RootCAs: authorities, ClientCAs: authorities, ClientAuth: tls.RequireAndVerifyClientCert,
	}, nil
}

func (d directory) checkMember(address string) error {
	c, err := d.read()
	if err != nil {
		return err
	}
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return err
	}
	own := c.Certificates[0]
	if !ofMember(own.Leaf) {
		return errors.New("it is for a client, because it lacks the extended key usage serverAuth")
	}
	intermediates := x509.NewCertPool()
	for _, der := range own.Certificate[1:] {
		i, err := x509.ParseCertificate(der)
		if err != nil {
			return err
		}
		intermediates.AddCert(i)
	}
	_, err = own.Leaf.Verify(x509.VerifyOptions{
		DNSName: host, Roots: c.RootCAs, Intermediates: intermediates, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	})
	return err
}

// ClientHandshake implements credentials.TransportCredentials.
func (d directory) ClientHandshake(ctx context.Context, authority string, c net.Conn) (net.Conn, credentials.AuthInfo, error) {
	config, err := d.read()
	if err != nil {
		return nil, nil, err
	}
	return credentials.NewTLS(config).ClientHandshake(ctx, authority, c)
}

// ServerHandshake implements credentials.TransportCredentials.
func (d directory) ServerHandshake(c net.Conn) (net.Conn, credentials.AuthInfo, error) {
	config, err := d.read()
	if err != nil {
		return nil, nil, err
	}
	return credentials.NewTLS(config).ServerHandshake(c)
}

// Info implements credentials.TransportCredentials.
func (d directory) Info() credentials.ProtocolInfo { return credentials.NewTLS(nil).Info() }

// Clone implements credentials.TransportCredentials.
func (d directory) Clone() credentials.TransportCredentials { return d }

// OverrideServerName implements credentials.TransportCredentials. gRPC does not use it any more.
func (d directory) OverrideServerName(string) error { return errors.ErrUnsupported }
