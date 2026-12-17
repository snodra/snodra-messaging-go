package snodra

import (
	"context"
	"fmt"
	"math"
	"net"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// target is one entry of the hub addresses: a hub at host:port, or a DNS name whose every
// address (on its port) is a hub.
type target struct {
	address string // host:port; for a DNS target the name and the port
	dns     bool   // a dns:///name:port target, resolved again every dnsRefresh
}

// String is the target as configured: host:port or dns:///name:port.
func (t target) String() string {
	if t.dns {
		return dnsScheme + t.address
	}
	return t.address
}

// hostPort splits the target's address.
func (t target) hostPort() (host, port string) {
	i := strings.LastIndexByte(t.address, ':')
	return t.address[:i], t.address[i+1:]
}

const dnsScheme = "dns:///"

// hostPortPattern is one static or DNS entry: a host name or IPv4 address, or an IPv6 literal
// in brackets, then a port of up to five digits; no scheme, path, query or credential.
var hostPortPattern = regexp.MustCompile(`^(\[[0-9A-Za-z:.%]+\]|[^\s:/\[\]@?#]+):([0-9]{1,5})$`)

// splitHostPort splits a validated host:port entry, checking the port is from 1 to 65535.
func splitHostPort(s string) (host, port string, ok bool) {
	m := hostPortPattern.FindStringSubmatch(s)
	if m == nil {
		return "", "", false
	}
	n, err := strconv.ParseUint(m[2], 10, 16)
	if err != nil || n == 0 {
		return "", "", false
	}
	return m[1], m[2], true
}

// parseTargets reads the hub addresses ([HubAddress], SNODRA_SERVER_ADDRESS): a list of host:port (a
// static:// prefix optional; an IPv6 literal in brackets), in order, repeats removed; or exactly one
// dns:///name:port. Each entry needs a non-empty host and a port from 1 to 65535. It fails when they
// name no hub, when a DNS target is not alone, when an entry is not host:port, and for any other
// scheme (http://, https://, grpc://, ...): an address never turns TLS on.
func parseTargets(addresses []string) ([]target, error) {
	var entries []string
	for _, a := range addresses {
		if e := strings.TrimSpace(a); e != "" {
			entries = append(entries, e)
		}
	}
	if len(entries) == 0 {
		return nil, fmt.Errorf("snodra: the hub address (HubAddress, SNODRA_SERVER_ADDRESS) names no hub")
	}
	if slices.ContainsFunc(entries, func(e string) bool { return strings.HasPrefix(e, "dns:") }) {
		if len(entries) > 1 {
			return nil, fmt.Errorf("snodra: hub addresses %q (HubAddress, SNODRA_SERVER_ADDRESS): a dns:/// target must be the only one", entries)
		}
		t, err := parseDNSTarget(entries[0])
		if err != nil {
			return nil, err
		}
		return []target{t}, nil
	}
	var out []target
	for _, e := range entries {
		hostport := strings.TrimPrefix(e, "static://")
		if strings.Contains(hostport, "://") {
			return nil, fmt.Errorf("snodra: hub address %q (HubAddress, SNODRA_SERVER_ADDRESS) has a scheme other than static:// or dns:///; "+
				"TLS comes only from SNODRA_SERVER_TLS_ENABLED", e)
		}
		if _, _, ok := splitHostPort(hostport); !ok {
			return nil, fmt.Errorf("snodra: hub address %q (HubAddress, SNODRA_SERVER_ADDRESS) is not host:port with a port from 1 to 65535", e)
		}
		t := target{address: hostport}
		if !slices.Contains(out, t) {
			out = append(out, t)
		}
	}
	return out, nil
}

// parseDNSTarget reads dns:///name:port, with these rules: no DNS server
// authority, a name without a path or query, a port from 1 to 65535.
func parseDNSTarget(entry string) (target, error) {
	bad := func(why string) error {
		return fmt.Errorf("snodra: hub address %q (HubAddress, SNODRA_SERVER_ADDRESS): %s", entry, why)
	}
	name, ok := strings.CutPrefix(entry, dnsScheme)
	if !ok {
		return target{}, bad("only dns:///name:port is supported (no DNS server authority)")
	}
	host, port, ok := splitHostPort(name)
	if !ok {
		return target{}, bad("dns:///name:port needs a host name and a port from 1 to 65535, with no path or query")
	}
	return target{address: host + ":" + port, dns: true}, nil
}

// hubIDOf is the id of a hub: its RegisterAck.hub_id, or, when that is empty (a real hub always
// names itself), its target as host:port without a static:// prefix.
func hubIDOf(ackID, target string) string {
	if ackID != "" {
		return ackID
	}
	return strings.TrimPrefix(target, "static://")
}

// oneFamily is the targets of one DNS answer on port: its IPv4 addresses when it has any, else
// its IPv6 ones (as [ip]:port, without a zone), in order, without repeats. A dual-stack name
// lists every hub under both families; two streams of one instance to one hub would replace
// each other.
func oneFamily(ips []net.IPAddr, port string) []string {
	v4 := slices.ContainsFunc(ips, func(a net.IPAddr) bool { return a.IP.To4() != nil })
	var out []string
	for _, a := range ips {
		if (a.IP.To4() != nil) != v4 {
			continue
		}
		t := net.JoinHostPort(a.IP.String(), port)
		if !slices.Contains(out, t) {
			out = append(out, t)
		}
	}
	return out
}

// shareOf is the permits one stream offers when n hubs share max: ceil(max / n), n 0 counting
// as 1, never 0.
func shareOf(total, n int) uint32 {
	n = max(n, 1)
	return uint32(min((total+n-1)/n, math.MaxUint32))
}

// resolver turns the name and port of a dns:/// target into hub targets (host:port).
type resolver func(ctx context.Context, host, port string) ([]string, error)

// lookupTargets is the resolver of the system: the name's addresses, of one family.
func lookupTargets(ctx context.Context, host, port string) ([]string, error) {
	ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, err
	}
	return oneFamily(ips, port), nil
}

// withResolver replaces the resolver of a dns:/// target (tests).
func withResolver(r resolver) Option {
	return func(c *config) error {
		c.resolve = r
		return nil
	}
}
