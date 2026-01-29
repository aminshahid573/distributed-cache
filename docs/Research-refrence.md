# Research References

This project, **Distributed In-Memory Cache with Eviction**, was designed and implemented based on established research papers, industry systems, and authoritative engineering references in the field of distributed systems and caching.

The following sources informed the architectural decisions, trade-offs, and implementation strategies used in this project.

---

## Distributed Key-Value Stores & Caching Systems

* **Dynamo: Amazon’s Highly Available Key-value Store**
  [https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf](https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf)

* **Scaling Memcache at Facebook**
  [https://research.facebook.com/publications/scaling-memcache-at-facebook/](https://research.facebook.com/publications/scaling-memcache-at-facebook/)

* **Bigtable: A Distributed Storage System for Structured Data**
  [https://research.google/pubs/pub27898/](https://research.google/pubs/pub27898/)

---

## Data Distribution & Consistent Hashing

* **Consistent Hashing and Random Trees** – Karger et al.
  [https://people.csail.mit.edu/karger/Papers/consistent-hashing.pdf](https://people.csail.mit.edu/karger/Papers/consistent-hashing.pdf)

* **Amazon Dynamo – Data Partitioning and Ring Architecture**
  [https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf](https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf)

---

## Cache Eviction Algorithms

* **Caching with LRU Policy**
  [https://ieeexplore.ieee.org/document/89295](https://ieeexplore.ieee.org/document/89295)

* **An O(1) Algorithm for Implementing the LFU Cache Eviction Scheme**
  [https://dl.acm.org/doi/10.1145/127344.127348](https://dl.acm.org/doi/10.1145/127344.127348)

* **CLOCK: An Efficient Approximation of LRU**
  [https://web.cs.wpi.edu/~rek/DCS/D04/Clock.pdf](https://web.cs.wpi.edu/~rek/DCS/D04/Clock.pdf)

* **Redis Eviction Policies Documentation**
  [https://redis.io/docs/latest/develop/reference/eviction/](https://redis.io/docs/latest/develop/reference/eviction/)

---

## Memory Management in In-Memory Systems

* **Slab Allocation for Efficient Memory Management**
  [https://www.usenix.org/legacy/events/usenix03/tech/full_papers/slaballoc/slaballoc.pdf](https://www.usenix.org/legacy/events/usenix03/tech/full_papers/slaballoc/slaballoc.pdf)

---

## Replication, Consistency & Fault Tolerance

* **Eventually Consistent** – Werner Vogels
  [https://www.allthingsdistributed.com/2008/12/eventually_consistent.html](https://www.allthingsdistributed.com/2008/12/eventually_consistent.html)

* **Replication Techniques in Distributed Systems**
  [https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/replication.pdf](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/replication.pdf)

---

## Consistency Models & CAP Theorem

* **Brewer’s Conjecture and the CAP Theorem**
  [https://www.cs.berkeley.edu/~brewer/cs262b-2004/PODC-keynote.pdf](https://www.cs.berkeley.edu/~brewer/cs262b-2004/PODC-keynote.pdf)

* **Consistency Models Explained (Jepsen)**
  [https://jepsen.io/consistency](https://jepsen.io/consistency)

---

## Failure Detection & Cluster Membership

* **The ϕ Accrual Failure Detector**
  [https://www.cs.cornell.edu/projects/ladis2009/papers/lakshman-ladis2009.pdf](https://www.cs.cornell.edu/projects/ladis2009/papers/lakshman-ladis2009.pdf)

* **Gossip Protocols**
  [https://www.cs.cornell.edu/home/rvr/papers/gossip.pdf](https://www.cs.cornell.edu/home/rvr/papers/gossip.pdf)

---

## TTL, Expiration & Background Maintenance

* **Timing Wheels: Efficient Timer Management**
  [https://www.cs.columbia.edu/~nahum/w6998/papers/sosp87-timing-wheels.pdf](https://www.cs.columbia.edu/~nahum/w6998/papers/sosp87-timing-wheels.pdf)

---

## Observability & Production Systems

* **Google Site Reliability Engineering Book**
  [https://sre.google/sre-book/table-of-contents/](https://sre.google/sre-book/table-of-contents/)

* **Dapper: Distributed Tracing at Google**
  [https://research.google/pubs/pub36356/](https://research.google/pubs/pub36356/)

---

## Consensus Algorithms (Future Enhancements)

* **In Search of an Understandable Consensus Algorithm (Raft)**
  [https://raft.github.io/raft.pdf](https://raft.github.io/raft.pdf)

---

## Core Reference Book

* **Designing Data-Intensive Applications** – Martin Kleppmann
  [https://dataintensive.net/](https://dataintensive.net/)

---

These references collectively guided the design choices related to data distribution, eviction strategies, replication, consistency guarantees, fault tolerance, and operational observability in this project. The system reflects well-established industry practices derived from both academic research and large-scale production systems.

