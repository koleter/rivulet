package tcpwire

import (
	"crypto/tls"
	"fmt"
	"net"
	"net/url"
)

func tlsConfig(config *tls.Config, server bool) (*tls.Config, error) {
	if config == nil {
		return nil, nil
	}
	c := config.Clone()
	if c.MinVersion < tls.VersionTLS12 {
		c.MinVersion = tls.VersionTLS12
	}
	if c.MaxVersion != 0 && c.MaxVersion < c.MinVersion {
		return nil, fmt.Errorf("TLS requires version 1.2 or newer")
	}
	if c.InsecureSkipVerify {
		return nil, fmt.Errorf("TLS certificate verification cannot be disabled")
	}
	if server {
		if len(c.Certificates) == 0 && c.GetCertificate == nil {
			return nil, fmt.Errorf("TLS server certificate required")
		}
		if c.ClientAuth != tls.NoClientCert && c.ClientAuth != tls.RequireAndVerifyClientCert {
			return nil, fmt.Errorf("use RequireAndVerifyClientCert for mutual TLS")
		}
		if c.ClientAuth == tls.RequireAndVerifyClientCert && c.ClientCAs == nil {
			return nil, fmt.Errorf("mutual TLS requires trusted client CAs")
		}
	}
	return c, nil
}

func endpoint(raw string, config *tls.Config) (string, *tls.Config, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", nil, err
	}
	if u.Scheme != "tcp" && u.Scheme != "tls" {
		return "", nil, fmt.Errorf("endpoint must use tcp:// or tls://")
	}
	if u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" {
		return "", nil, fmt.Errorf("invalid TCP endpoint")
	}
	if _, _, err = net.SplitHostPort(u.Host); err != nil {
		return "", nil, err
	}
	if u.Scheme == "tcp" {
		if config != nil {
			return "", nil, fmt.Errorf("TLS configuration cannot be used with a plaintext endpoint")
		}
		return u.Host, nil, nil
	}
	if config == nil {
		config = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	c := config.Clone()
	if c.ServerName == "" {
		c.ServerName = u.Hostname()
	}
	return u.Host, c, nil
}
