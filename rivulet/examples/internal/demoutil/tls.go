package demoutil

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
)

// LoadTLS uses an explicit CA and verifies peer names. Servers require client
// certificates when mutual is true.
func LoadTLS(caFile, certFile, keyFile, serverName string, serving, mutual bool) (*tls.Config, error) {
	if caFile == "" {
		if certFile != "" || keyFile != "" || serverName != "" {
			return nil, fmt.Errorf("tls-ca is required with TLS options")
		}
		return nil, nil
	}
	pem, err := os.ReadFile(caFile)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("tls-ca contains no valid CA certificates")
	}
	c := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots, ServerName: serverName}
	if (certFile == "") != (keyFile == "") {
		return nil, fmt.Errorf("tls-cert and tls-key must be provided together")
	}
	if certFile != "" {
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, err
		}
		c.Certificates = []tls.Certificate{cert}
	}
	if serving {
		if len(c.Certificates) == 0 {
			return nil, fmt.Errorf("TLS server requires tls-cert and tls-key")
		}
		if mutual {
			c.ClientAuth = tls.RequireAndVerifyClientCert
			c.ClientCAs = roots
		}
	}
	return c, nil
}
