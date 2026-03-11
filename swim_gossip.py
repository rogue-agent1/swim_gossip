#!/usr/bin/env python3
"""SWIM gossip protocol — scalable failure detection for distributed systems.

One file. Zero deps. Does one thing well.

SWIM (Scalable Weakly-consistent Infection-style Membership) uses randomized
probing + piggyback gossip for O(log n) failure detection. Used in Consul, Memberlist.
"""
import random, time, sys
from enum import Enum

class NodeState(Enum):
    ALIVE = "alive"
    SUSPECT = "suspect"
    DEAD = "dead"

class Member:
    __slots__ = ('id', 'addr', 'state', 'incarnation', 'updated_at')
    def __init__(self, id, addr=""):
        self.id = id
        self.addr = addr or f"10.0.0.{id}"
        self.state = NodeState.ALIVE
        self.incarnation = 0
        self.updated_at = time.time()

class SwimNode:
    def __init__(self, id, k_indirect=3, suspect_timeout=5.0):
        self.id = id
        self.members = {id: Member(id)}
        self.k = k_indirect
        self.suspect_timeout = suspect_timeout
        self.updates = []  # gossip queue: (member_id, state, incarnation)
        self.seq = 0

    def join(self, member_id):
        if member_id not in self.members:
            m = Member(member_id)
            self.members[member_id] = m
            self.updates.append((member_id, NodeState.ALIVE, 0))

    def _pick_target(self):
        others = [m for m in self.members if m != self.id and self.members[m].state != NodeState.DEAD]
        return random.choice(others) if others else None

    def _pick_indirect(self, exclude):
        others = [m for m in self.members if m != self.id and m != exclude and self.members[m].state != NodeState.DEAD]
        return random.sample(others, min(self.k, len(others)))

    def probe_round(self, network):
        """One SWIM protocol round."""
        target = self._pick_target()
        if target is None:
            return
        self.seq += 1
        # Direct ping
        ack = network.ping(self.id, target)
        if ack:
            return
        # Indirect ping via k random members
        indirect_ack = False
        for relay in self._pick_indirect(target):
            if network.indirect_ping(self.id, relay, target):
                indirect_ack = True
                break
        if not indirect_ack:
            self._suspect(target)

    def _suspect(self, member_id):
        m = self.members.get(member_id)
        if m and m.state == NodeState.ALIVE:
            m.state = NodeState.SUSPECT
            m.updated_at = time.time()
            self.updates.append((member_id, NodeState.SUSPECT, m.incarnation))

    def check_suspects(self):
        now = time.time()
        for m in self.members.values():
            if m.state == NodeState.SUSPECT and now - m.updated_at > self.suspect_timeout:
                m.state = NodeState.DEAD
                self.updates.append((m.id, NodeState.DEAD, m.incarnation))

    def receive_update(self, member_id, state, incarnation):
        if member_id not in self.members:
            self.members[member_id] = Member(member_id)
        m = self.members[member_id]
        if incarnation > m.incarnation or (incarnation == m.incarnation and state.value > m.state.value):
            m.state = state
            m.incarnation = incarnation
            m.updated_at = time.time()

    def get_gossip(self, max_items=5):
        items = self.updates[:max_items]
        self.updates = self.updates[max_items:]
        return items

    def alive_members(self):
        return [m.id for m in self.members.values() if m.state != NodeState.DEAD]

class SimNetwork:
    def __init__(self, nodes, drop_rate=0.0):
        self.nodes = {n.id: n for n in nodes}
        self.drop_rate = drop_rate

    def ping(self, src, dst):
        if random.random() < self.drop_rate or dst not in self.nodes:
            return False
        # Piggyback gossip
        for mid, state, inc in self.nodes[src].get_gossip(3):
            self.nodes[dst].receive_update(mid, state, inc)
        return True

    def indirect_ping(self, src, relay, target):
        if relay not in self.nodes:
            return False
        return self.ping(relay, target)

def main():
    print("SWIM Gossip Protocol Simulation\n")
    nodes = [SwimNode(i) for i in range(10)]
    # Everyone knows everyone
    for n in nodes:
        for m in nodes:
            if m.id != n.id:
                n.join(m.id)
    net = SimNetwork(nodes, drop_rate=0.0)
    print(f"Cluster: {len(nodes)} nodes, all alive")
    # Simulate node 7 dying
    del net.nodes[7]
    print("Node 7 removed from network\n")
    for round in range(20):
        for n in net.nodes.values():
            n.probe_round(net)
            n.check_suspects()
    # Check detection
    for n in sorted(net.nodes.values(), key=lambda x: x.id):
        state = n.members[7].state.value if 7 in n.members else "unknown"
        print(f"  Node {n.id} sees node 7 as: {state}")
    detected = sum(1 for n in net.nodes.values() if n.members.get(7, Member(7)).state == NodeState.DEAD)
    print(f"\n{detected}/{len(net.nodes)} nodes detected failure ✓")

if __name__ == "__main__":
    main()
