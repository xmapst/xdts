package mesh

import (
	"errors"
	"slices"

	metav1 "xdts.io/mysql/proto/meta/v1"
)

const (
	RelayAuto     = "auto"
	RelayPrefer   = "prefer"
	RelayRequired = "required"
)

type relayPolicy struct {
	mode   string
	relays []string
}

// ValidateRelayPolicy checks strategy and logical node identities without
// requiring the designated relays to be online.
func ValidateRelayPolicy(selfID, mode string, relays []string) error {
	switch mode {
	case "", RelayAuto:
		if len(relays) != 0 {
			return errors.New("automatic relay policy requires an empty relay list")
		}
	case RelayPrefer, RelayRequired:
		if len(relays) == 0 {
			return errors.New("relay policy requires at least one relay")
		}
	default:
		return errors.New("unsupported relay policy")
	}
	seen := make(map[string]bool, len(relays))
	for _, id := range relays {
		if !metav1.ValidID(id) || id == selfID || seen[id] {
			return errors.New("relay list contains an invalid or duplicate node ID")
		}
		seen[id] = true
	}
	return nil
}

// RequiresRelay reports whether the local node requires relays for business
// connections.
func (n *Node) RequiresRelay() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return !n.anchor && n.policy.mode == RelayRequired
}

// The directory and policy are both owned by n.mu. Manager and relay
// infrastructure connections keep the automatic routing behavior.
func (n *Node) policyForLocked(peer Peer) relayPolicy {
	if n.anchor || peer.Anchor {
		return relayPolicy{}
	}
	return n.policy
}

func (n *Node) routeAllowedLocked(peer Peer, via string) bool {
	policy := n.policyForLocked(peer)
	if policy.mode != RelayRequired {
		return true
	}
	relay := n.members[via]
	return relay.Relay && relay.RelayOnly && slices.Contains(policy.relays, via)
}

func (n *Node) dedicatedRelayLocked(id string) *link {
	l := n.links[id]
	if l == nil || l.via != "" || !l.peer.Relay || !l.peer.RelayOnly || l.peer != n.members[id] || l.IsClosed() {
		return nil
	}
	return l
}
