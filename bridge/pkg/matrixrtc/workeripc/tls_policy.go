package workeripc

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"math/big"
	"net"
	"time"
)

var ErrTLSDefaultPolicy = errors.New("the Go MatrixRTC TLS provider must offer X25519MLKEM768 first")

// CheckTLSDefaultPolicy verifies the actual default Go client used by the
// pinned HTTP and WebSocket transports. It is a local provider self-test,
// not a claim about application-level crypto or a remote server handshake.
func CheckTLSDefaultPolicy(ctx context.Context) error {
	return checkTLSDefaultPolicy(ctx, nil)
}
func checkTLSDefaultPolicy(ctx context.Context, configured []tls.CurveID) error {
	if ctx == nil || ctx.Err() != nil {
		return ErrTLSDefaultPolicy
	}
	test, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	public, private, e := ed25519.GenerateKey(rand.Reader)
	if e != nil {
		return e
	}
	now := time.Now()
	subject := x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "MatrixRTC local TLS fixture"},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Minute), DNSNames: []string{"matrixrtc.invalid"},
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, e := x509.CreateCertificate(rand.Reader, &subject, &subject, public, private)
	if e != nil {
		return e
	}
	cert, e := x509.ParseCertificate(der)
	if e != nil {
		return e
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	client := &tls.Config{ServerName: "matrixrtc.invalid", RootCAs: pool, CurvePreferences: configured}
	for _, hybrid := range []bool{true, false} {
		left, right := net.Pipe()
		server := &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: private}},
			CurvePreferences: []tls.CurveID{tls.CurveP384, tls.X25519}, SessionTicketsDisabled: true}
		want := tls.X25519
		if hybrid {
			server.CurvePreferences = []tls.CurveID{tls.X25519MLKEM768, tls.X25519}
			want = tls.X25519MLKEM768
		}
		server.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			if len(hello.SupportedCurves) == 0 || hello.SupportedCurves[0] != tls.X25519MLKEM768 {
				return nil, ErrTLSDefaultPolicy
			}
			return nil, nil
		}
		result := make(chan error, 1)
		go func() { result <- tls.Server(left, server).HandshakeContext(test) }()
		peer := tls.Client(right, client.Clone())
		e = peer.HandshakeContext(test)
		right.Close()
		left.Close()
		remoteErr := <-result
		state := peer.ConnectionState()
		if e != nil || remoteErr != nil || !state.HandshakeComplete || state.Version != tls.VersionTLS13 ||
			(hybrid && state.CurveID != want || !hybrid && state.CurveID != tls.X25519 && state.CurveID != tls.CurveP384) || len(state.VerifiedChains) == 0 {
			return fmt.Errorf("%w: hybrid=%t client=%v server=%v ready=%t version=%x group=%v", ErrTLSDefaultPolicy, hybrid, e, remoteErr, state.HandshakeComplete, state.Version, state.CurveID)
		}
	}
	return nil
}
