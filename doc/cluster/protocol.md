# Protocol

Status: *proposed*. Before any of it is coded it is written as a
specification and model checked; see [verification.md](verification.md).
The leases (2.3) and the group protocol (3 to 5) have been, and the rules
below are as that left them; what the models still leave out is listed
there. The rules are numbered so that the specification, the simulator's
checkers and the code can refer to them.

## 1. Model

- **Nodes** crash and restart. What a node flushed before a crash is still
  there after it; nothing else is promised. Every start of a node daemon is
  a new *incarnation*.
- **The network** is asynchronous. Messages are lost, delayed, duplicated
  and reordered. Partitions happen, also in one direction only.
- **Clocks** are not synchronised. Each node measures an interval with a
  relative error of at most *rho*. Clocks are used for leases only: reads at
  a primary, and how long the authority waits before it gives up on a node.
  The safety of writes does not depend on them.
- **No Byzantine faults.** Authenticated peers follow the protocol. A disk
  returns what was written or an error; bcachefs checksums turn silent
  corruption into errors.

## 2. The authority

### 2.1 What it is

A Raft group. Its state machine is the cluster map; a command changes the
map and gives it the next epoch. The implementation is our own and small:
leader election with pre-vote, log replication, snapshots (the whole map),
membership changes one server at a time, non-voting followers, and a lead
that can be handed over.

The leader sends an entry to a member once. While entries are on their
way to a member it is sent no others: what is proposed meanwhile goes
together when it has answered. The commit point is sent as it moves, and
so is every round (2.3), in appends without entries that begin after
those on their way. A member that does not hold what an append begins
after says how far its log goes, and is sent the entries from there
again. So a member that is slow or away is sent one append a round, and
no answer sets off more than one append to a member.

A leader can hand the lead over. It asks a voter that holds its whole log,
the one that answered last, to stand for election. That voter stands at
once, without asking first whether it would win, and its request for votes
says that the leader asked for it: a member that hears the leader gives no
vote otherwise. The leader leads until another does, and proposes nothing
meanwhile, since with an entry more the log of the voter that it asked
would be too short to win. If it still leads an election timeout later, it
goes on as before. What the leases stand on is untouched (2.3): the rounds,
and the time since a leader began to lead.

A store node keeps its Raft state in its instance, in the cluster
personality's state btree. A witness keeps it in a file.

### 2.2 Commands

| Command | Proposed by | Notes |
|---|---|---|
| Join a node | the new node, through any member | Assigns a node id. The node starts down and out. |
| Register an incarnation | a node, at every start | Fences the node's earlier incarnation (2.4). |
| Mark a node down or up | the leader, from leases | 2.3. |
| Set a store in, draining or out | the operator; the leader when a node stays down long | Placement reacts. |
| Change labels, addresses, weight, disks | the operator or the node | The map counts no more copies on a store than it has disks for (5). |
| Create, change, delete a pool | the operator | Placement reacts. A pool is given no minimum that a group of it does not have in sync and up (3.5). |
| Shrink a group's in-sync set | the group's primary | 3.5. |
| Promote a learner | the group's primary | 3.5. |
| Release and name a primary | the leader | 3.5. |
| Add a learner, remove a replica, lower local copies, set the target | the leader's balancer | Section 5. |
| Raise local copies | the store that has made them | Section 5. |
| Change the voters | the leader | 2.5. |
| Settings, feature level | the operator | |

Every command about a group names the group epoch it was computed against
and is refused if the group has changed since. A new target names none: it
is the leader's own, made over the group as it is. The group is at a new
epoch with it all the same, since its members act on the target, and what
one of them proposed for the target before is refused. The leader may put
many group changes into one epoch, for example all the groups of a node
that went down.

The epoch of the map is the index, in the authority's log, of the entry
that made it. So a delta of the map is an entry of that log, and an entry
that is no command passes an epoch as well: a leader's first, and a change
of the voters.

The leader has one entry on its way at a time, made from the map as it is
with every entry before it applied, and of about so many changes at the
most (9). What the leader has to change itself goes first. Then a step of
the voters (2.5) and what others ask for take turns, so that neither keeps
the other waiting. A member that is asked for a change passes the request
on to the leader, and again until it is answered; the answer says what the
log made of each change, and at which epoch. What stands on the leader's
knowledge of the leases - a start that is registered, a node down or up, a
primary named - is refused when anyone asks for it.

### 2.3 Leases

The authority decides which nodes are up. A node may act as a primary only
while it holds a lease, so that the authority can know when a node it
cannot reach has stopped serving.

- **L1.** A node sends the leader a heartbeat every *h*. It carries the
  node's incarnation and the number drawn for it (2.4), the map epoch the
  node has applied, and the node's clock at the send, which the
  acknowledgement brings back. Store statistics are to travel with it as
  well; there are none yet.
- **L2.** The leader acknowledges a heartbeat only after it has confirmed
  that it is still leader, by a round with a quorum of voters that it
  started after the heartbeat arrived. One round serves every heartbeat
  waiting for it. The acknowledgement carries the current epoch. What
  changed in the map reaches the node by the authority's log, which the
  leader sends to every node of the map, with a vote or without. Only a
  node that the map says is up is acknowledged: one that is down is marked
  up first, and the log shows it what it lost.
- **L3.** A node that receives the acknowledgement of a heartbeat it sent
  at its time *t* holds a lease until *t + D*, once it has applied the map
  up to the epoch of the acknowledgement.
- **L4.** The leader marks a node down no earlier than
  *W = D (1 + rho) / (1 - rho)* plus a margin after the arrival of the last
  heartbeat it acknowledged. A new leader marks no node down during its
  first *W*, and neither does a leader that did not run for *h* or longer,
  from when it runs again: the heartbeats that arrived meanwhile it has yet
  to read. From the moment a leader proposes to mark a node down until
  that command is applied, it acknowledges no heartbeat of the node, and a
  new leader acknowledges none before it has applied every command it
  inherited.

*Claim A.* When the map says a node is down, that node holds no lease. The
node's lease runs from its send time, which is before the leader's receive
time, and *W* covers the worst case of both clocks. A lease granted by a
deposed leader is covered too: by L2 the heartbeat reached it before the
new leader was elected, and the new leader waits *W* from its election. A
command that marks a node down may be committed by a later leader than the
one that proposed it; by L4 neither grants the node a lease in between.

*Claim B.* A node whose heartbeat reports applied epoch *E* holds no role it
lost in an epoch up to *E*. This is L3: the lease is only extended once the
map is applied that far.

### 2.4 Node life cycle

- **Join.** A node with a formatted instance and the cluster secret asks any
  member to join. The authority assigns its id, and the member hands it a
  snapshot to start from. It follows the map as a non-voter from then on,
  down and out until it first comes up.
- **Incarnation.** At every start a node registers a new incarnation. In
  the same command every group it was primary of gets a new epoch (it may
  be named primary again). An open of an instance is exclusive, so the old
  incarnation is certainly gone. The node counts its starts itself, in its
  instance, and draws a number for each: two daemons that count alike, one
  of them on a copy of the other's disks, are told apart by it, and the
  one that finds the other registered stops. A node never resumes an epoch
  it led before a restart: it has lost its unflushed log tail and could
  otherwise give one entry id to two entries. And it does nothing for a
  group, as primary or as replica, before it has applied the map that
  holds its registration: no map it applied before the restart is newer,
  and it may not have kept the last of them.
- **Down and up.** By lease, 2.3. Going down changes the node's groups, 3.5.
- **Stop.** A node that is stopped on purpose says so first. If it leads
  the authority it hands the lead over (2.1), so that the others need not
  wait for an election timeout to find out. Its groups go to others as
  after a crash: when its lease has run out, or when it has started again.
  A stop that lets them go first is the node shell's (plan.md, phase 4).
- **Draining and out.** The operator drains a store: placement moves its
  replicas elsewhere, if there is an elsewhere, and the store serves until
  they are there. A store that is in and stays down for long is put out by
  the leader, and its replicas are made again elsewhere; it is in again
  when it comes up. A store that is draining stays so, up or down, or
  coming up would undo what the operator asked for.
- **Remove.** A node that is down, holds no replica, is named by no target
  and has no vote is deleted from the map, on the operator's word. Node
  ids are not reused. The map marks which nodes vote (2.5), so that every
  node refuses the same removal. A node that reads of its own removal
  stops for good, and it may do so while the map has it down; with a vote,
  it could be the one that the voters left cannot do without. A store that
  is to leave is drained, and stopped once the map has it draining, with no
  replica, no target and no vote. One that is stopped before may have a
  vote on its way to it: the map then refuses to delete it, and it has to
  run once more to give the vote back.

### 2.5 Voters, two nodes and the witness

The leader manages the voters by itself.

| Store nodes | Voters |
|---|---|
| 1 | That node. |
| 2, with a witness | Both nodes and the witness. Any one of the three may fail. |
| 2, no witness | One of the two, here called the first: the leader, when the two become two. The second follows without a vote. Not a supported cluster. |
| 3 or 4 | Three nodes. |
| 5 and up | Five nodes, spread over racks. |

The table is read over the stores that are in, and those that are draining
for as long as they hold a replica or a target names them. A node that is
down counts only while it has a vote. It keeps the vote until it is put
out; without one it is given none and is not waited for, or the voters
would rest at two on their way to three. The witness votes while it is in,
and only with two stores.

The leader takes the voters there one at a time, each step an entry of the
log, and the map marks the votes as the entry is applied. A node is added
before one is removed. A vote goes to a node that follows: it has answered
since the leader last looked, and holds what was committed then. Of the
nodes to remove, one that does not follow goes first and the leader itself
last. A step is taken only when most of the voters after it follow,
because nothing is committed after it until they have it.

The step that takes the leader's own vote is not the leader's to take. It
hands the lead over (2.1), and the voter that leads then takes the step, so
that at no time the cluster is without a leader. If no voter comes to lead
within an election timeout, the leader gives its vote away after all and
steps down, and the others elect one.

**Two nodes without a witness** are not a supported cluster, and the
command line sets none up unless it is forced to. The state has to be safe
all the same: a cluster comes to it when its witness is lost for good. If
the second node fails, the first carries on by itself. If the first fails,
nothing changes the map, and the second stops serving when its leases run
out; it goes on when the first is back. No command promotes the second. It
cannot know which writes the first accepted alone, nor whether the first
is dead at all, and an operator who is wrong about that has made two
clusters of one. This is why the witness exists.

**A lost quorum.** Voters that are lost for good, two of three or the one
of two, leave a cluster that does not come back by itself. To bring up
what is left of it is recovery: offline, by hand, and at the loss of what
only the lost nodes held. That is a tool of phase 6 (plan.md).

**The witness** is `bcachefs cluster witness` on any third machine. It
holds the map and votes. It has no store and takes no part in groups.

## 3. Groups

### 3.1 Configuration

A group's configuration is its epoch, its primary, its in-sync set *S* and
its learners. It changes only through the authority. A node learns it from
the map.

- **P1.** A node acts as primary of a group only in the epoch in which the
  map names it, only in the incarnation that learned that epoch, and only
  while it holds a lease.
- **P2.** The authority names a new primary for a group only when the
  previous one is fenced: marked down (Claim A), re-incarnated (2.4), or
  seen at an epoch in which the group has no primary (Claim B). A planned
  change of primary therefore takes two epochs: one that releases the
  group, and, once the old primary has been seen at it, one that names the
  new primary. The leader pushes the first to the old primary, which answers
  with a heartbeat at once, so the gap is two round trips.

From P1 and P2: at any instant at most one node serves a group. A new
primary may therefore start as soon as it has learned its epoch.

### 3.2 The log

Each replica keeps the group's log. An entry has an id *(epoch, seq)*, an
operation, the request id of the client that asked for it, and its payload
or a reference to payload stored beside it.

- **G1.** Only the primary creates entries, in its own epoch, with
  consecutive *seq* after the last entry of its log.
- **G2.** A replica accepts appended entries only from the primary of the
  epoch the replica is in, and only if its log holds the entry before the
  first one appended. If an entry it holds has the same *seq* as an
  appended one and another epoch, it removes that entry and everything
  after it, then appends. It never removes an entry at or below the commit
  point it knows; no append of a correct primary asks for that (I3).
- **G3.** A replica acknowledges entries only when they and their payload
  are durable. The acknowledgement names the last entry of its log that the
  replica has compared with the log of the primary of its epoch. That is
  not the end of its own log, which may still carry a tail that an earlier
  primary left.
- **G4.** The commit point is the highest *seq* that is durable on the
  primary, on every member of *S*, and on every learner whose promotion the
  primary has proposed. It never moves back, and it does not move while
  *S* is smaller than the pool's minimum (3.5).
- **G5.** A replica applies entries in order, and only up to the commit
  point. Its data is never ahead of what it has applied: what it fetches
  from another replica it takes only when it has itself applied as far as
  the other had (4.3).
- **G6.** The primary replies to a client only after the entry is
  committed.
- **G7.** A replica that has learned a newer epoch of a group acknowledges
  nothing appended in an older one. A restart does not make it forget
  (2.4).

Applying after commit means that an entry which never commits is never
applied anywhere. When a replica's log diverges from the primary's, G2
drops the tail and nothing has to be undone.

### 3.3 A write

1. The client sends the operation to the primary, with a request id.
2. The primary checks the request id against recent entries (3.7), the
   operation's precondition against the object as the entries already in
   its log leave it, and that as many members of *S* as the pool's minimum
   are up (3.5). It appends an entry (G1) and sends it to *S* and to the
   learners. An operation whose precondition does not hold gets an entry
   as well, one that changes nothing: the refusal is then the one result
   of the request, also for a copy of it that arrives late (3.7).
3. Each replica that can apply the entry (G9) makes it durable and
   acknowledges (G3). The primary does the same on its own store, in
   parallel.
4. When G4 covers the entry it is committed, and the primary replies. It
   applies the entry then or soon after; a reply that carries data from the
   object waits for that.
5. The others learn the new commit point with the next entries, or by
   itself when none follow, and apply. Each names in its acknowledgements
   the commit point that it knows, so that one that was lost on the way is
   sent again.

A precondition says what the operation expects of its object, or a batch
of keys of its map: that it is absent, that it is present, or that it is
at a version. The primary holds it against the object at the end of its
log, where the entry of the operation then is: nothing comes between the
two. Of the entries that its store has yet to apply it knows what they
change, and it asks the store for the rest. Until the store has answered,
the operation keeps a place among the entries that wait to be committed. A
primary that is missing the object (4.3) and holds no entry that says what
is there has nothing to hold the precondition against: it tells the client
to come again, or that the object is unfound (4.6).

On each replica the synchronous disk waits are the write of the payload to
data buckets, which small writes skip by carrying their payload in the
entry, and one journal flush ([store.md](store.md#writes)). One instance
per host means one journal, so all the groups of a host share their
flushes.

### 3.4 A read

The primary answers reads from applied state, under P1. A read of an
object waits until every committed entry for that object is applied. Reads
at other replicas are not in the first version.

A primary has a bounded number of reads at its store at a time, and tells
one beyond them to come again. A read that arrives again while the store
has it is answered once.

### 3.5 Changing the configuration

- **Shrink.** Only a group's primary has a member taken out of *S*, and
  only when that lets the group commit: without the member, as many
  members of *S* as the pool's minimum are left on nodes that the map says
  are up. Where that holds, the primary asks the authority to remove a
  member that the map says is down, at once, and one that is up when it
  has waited too long for it to acknowledge an entry. It commits nothing
  until the answer is in the map. The authority holds every shrink to the
  same rule and never removes the primary, so the last member of *S* stays
  as well. A removed member stays a replica, as a learner: it has to be
  brought up to date and promoted before it counts again, and until then
  the map does not know of it that it holds every acknowledged write. That
  is a price for going on, and is not paid for a group that could not go
  on.
- **A node that is marked down** stays in the in-sync sets. *S* is so at
  all times the set that the last commit needed, and each of its members
  holds every acknowledged write, up or down: the authority never has to
  judge, of nodes that fell silent together, which may go on. Every group
  that the node is a replica of gets a new epoch, also where it is a
  learner, so that a promotion proposed before lapses and the group's
  primary starts again (3.6).
- **Promote.** When a learner's log matches the primary's up to the commit
  point and the learner is complete as that log leaves it (4.1), as its
  acknowledgements tell, the primary proposes to promote it. A primary
  that has not finished starting (3.6) may know a lower commit point than
  the primary before it reached; until it has, the learner must hold its
  whole log. From the proposal on, the primary counts the learner in G4.
  The authority promotes no learner that is down. A proposal lapses when
  the group's epoch changes, and only then does the primary stop counting
  the learner. A primary asks for one change of its group at a time: a
  member that is lost goes first, then a learner comes in, and then a
  primary that is to leave lets the group go. What it asks for is made
  unless the group is at another epoch by then (I17): the authority holds
  such a change against the group, against the pool's minimum, and against
  which of the nodes that it counts on are up; and a group is at a new
  epoch when a node of it goes down, or its pool has another minimum. So
  no primary waits for a change that is not to come.
- **Change of primary.** Planned: P2, when a member that is to lead the
  group before its primary is in sync and up (5). On failure: when the
  authority marks the primary down it names, in the same epoch, another
  member of *S* that is up, and of those the one that is to lead the group
  before the others. The new primary has the old one removed before it can
  commit, or waits for it where the minimum keeps it in. If no other member
  is up, the group has no primary until one is: the authority names the
  first member of *S* that comes up, whichever it is, and that one has the
  others removed as far as the minimum allows.
- **No member left.** If every member of *S* is down, the group is offline
  until one of them returns. No other replica can be known to have every
  acknowledged write. An operator who knows that they are gone for good
  can force a learner in, accepting the loss.
- **Below the minimum.** While fewer members of *S* than the pool's minimum
  are up, none is taken out and the group waits for them. It refuses
  writes, which it could not commit. It serves reads only if its primary
  had nothing left to commit when it started (3.6). When enough of them
  are up again the group goes on, without those that are still down, and
  a member that returns needs no recovery: it is in sync, and the stream
  (4.2) brings it what the primary holds. So neither a shrink nor a step
  of placement (5) leaves *S* smaller than the minimum (I16): whatever
  fails, the map goes on naming that many nodes that have every
  acknowledged write in their logs, and that hold its data or know that
  they have yet to fetch it (4.1). No entry is committed, answered or read
  on fewer stores than the minimum (G4).
- **Another minimum.** The minimum counts stores, and is the operator's to
  change. A pool is made with no fewer members to a group than its
  minimum. The operator lowers it for a pool to go on with the stores that
  are left: the primaries then have the others taken out. It is raised
  when every group of the pool has that many members of *S* on nodes that
  are up, and not before. With another minimum every group of the pool is
  at a new epoch, so that a primary goes by one minimum for as long as it
  leads an epoch, and starts again (3.6) with the next.

### 3.6 Starting as primary

- **G8.** A new primary keeps its whole log. Before it serves, it makes the
  log of every member of *S* match its own (G2), commits every entry in it
  (G4), and applies them. Every change of a group's configuration starts
  its primary again in this way, also one that leaves the primary where it
  was: a role belongs to one epoch (P1).

In order:

1. Learn the epoch and hold a lease (P1).
2. Send every other member of *S* what follows the commit point, which it
   holds (I3), and so bring each log to match. A member that does not
   answer is handled as in 3.5.
3. Commit and apply the whole log. An entry whose fate was unknown is
   thereby committed; the client that sent it gets its answer when it
   retries (3.7). Below the minimum (3.5) the primary waits here.
4. Rebuild the table of recent request ids from the log.
5. Serve.

### 3.7 Request ids

A client names every operation *(client id, number)*. It draws the client
id at random every time it starts, so that a client that starts again
cannot use a number twice, and nobody has to keep a list of clients. The
entry records the request id. The primary keeps the request ids of the
entries in the retained part of the log, with their results, and answers a
repeated request from the table; a refusal is such a result (3.3). A
client that gets no reply, or is told the node is not the primary,
refreshes its map and sends the same request again. It asks the node that
told it of a newer map, or else each node that it knows of in its turn: of
those in an old map many may be gone. It gives up after the retry limit
(9), by a clock that goes on while the client is stopped, and then does not
know whether the operation took effect: a copy that is still on its way may
take effect yet, once.

How long a copy can be on its way bounds what a primary has to remember. A
connection that carries nothing for half the retry limit is given up with
what it carried, so a copy reaches a node within that time of its being
sent, or not at all. Every replica therefore keeps an entry for at least
twice the retry limit from when it wrote it, by its own clock at the worst
rates of the two (9), whatever else bounds its log, and the next primary
knows every request that can still come. A node that is stopped breaks
that count: its clock goes on, and what was sent to it meanwhile waits for
it. So a node that did nothing for half the retry limit takes it that it
was stopped, and its replicas keep what they hold for as long as if they
had written it then.

### 3.8 Why acknowledged writes survive

Let an entry be committed under epoch *e*: every member of *S(e)*
acknowledged it while still in *e* (G3, G4, G7).

- The primary of the next configuration is a member of *S(e)* (3.5), so it
  holds the entry, and by G8 it keeps it.
- Every other member of the next in-sync set either was in *S(e)*, holds
  the entry, and cannot lose it, because G2 only drops entries that conflict
  with the primary's log; or it was promoted, and then it held the log up
  to the commit point and was counted for every commit after (3.5).
- By induction the entry is in the log of every in-sync member of every
  later configuration, and a primary is always one of them.

An old primary cannot commit behind the back of a new one: it would need an
acknowledgement from the new primary, which G7 refuses. This holds with any
clocks.

## 4. Completeness and recovery

### 4.1 Missing sets

"In sync" is about the log. Whether a replica holds every *object* is
tracked beside it.

Each replica keeps, for each group, a persistent **missing set**: the
objects, byte ranges or map keys it does not hold at the version its log
says they have. A replica is *complete* for an object that is not in the
set. Entries enter the set in three ways: the log shows a change the
replica did not receive (4.3), local data is lost (4.5), or a backfill has
not reached the object yet, or has found it to differ (4.4).

A replica never serves, and never offers to a peer, anything in its missing
set. No other replica has to know the set: each keeps for itself the rule
that depends on it (G9), and asks the others for what it lacks.

A learner is promoted when its log is caught up and it is complete: its
missing set is empty, and no entry that it holds will add to it. A member
of *S* so holds every object, but for what it has lost since (4.5), and
counts as a copy, for placement and as the next primary. The log alone
would allow more: a learner whose missing set is explicit, one that is
not being backfilled and so knows by name what it lacks, could be counted
for writes at once and fetch afterwards. The specification shows that to
be safe. It is not done, because a move could then drop the last copy of
an object for a member that has yet to fetch it (10). Every
acknowledgement says whether the replica is complete as the log that it
names leaves it: the entries that it has compared with the primary's (G3).
What it holds beyond them is the tail of a primary that is one no more,
which is never applied, or entries that are not committed, which no replica
holds without the bytes of their writes (4.3).

### 4.2 The stream

The primary sends each replica its entries in order, and resends from the
last acknowledged entry after a reconnect, or when the replica has started
again. This covers every short interruption, and any interruption of a
member that stays in *S*: nothing is committed without it, so it lacks no
more than the entries that wait to be committed. A replica that could not
take an entry (G9) acknowledges again when it can, and the primary sends
from there.

An entry is sent as it is written, and does not wait until the one before
it is acknowledged. So an entry may reach a replica before the one that it
follows, or without it. The replica takes no entry without the one before:
it answers with the position of its log (4.3), and the primary sends again
at once, in one message, what follows the last entry that the replica
holds. Until the replica has acknowledged that message, it is sent no entry
by itself, which could arrive first, and what it says of its log brings
nothing more. The same holds of what a silent replica is sent again by the
clock. So a message that arrives out of order costs no wait, and one that
is lost costs a wait for the clock at the most. A replica whose node the
map has down is sent once more what it has not acknowledged, and then
again when the map has the node up or the replica has answered: a store
that is gone costs its groups no more than that.

A replica speaks when it is spoken to. So a learner that has every entry
is sent the commit point again, at intervals, until its promotion is
proposed: that it has become complete (4.1) it says in the acknowledgement
that follows. One whose node the map has down cannot be promoted (3.5) and
is not asked, until the map has the node up again.

### 4.3 Recovery from the log

The log is kept, without payloads, well past the point where entries are
applied. A replica trims its log from the oldest entry on: only entries
that it has applied, only those beyond the number that it keeps (9), and
none that a client may still ask for again (3.7). It lets more gather
than it keeps before it trims, so that a trim is worth a transaction of
the store. A replica that returns holding an entry of the primary's
retained part (its last one, or an earlier one when it has a tail to drop
by G2) receives the entries after it. For each it notes the object and the
range or keys touched in its missing set. Its log is then caught up. It
fetches the missing pieces at their current version from the other
replicas, and with the last of them it is complete and can be promoted
(4.1). A short outage costs exactly what changed during it: for a blob the
ranges written, for a map the keys written.

The primary does not ask where the log of a replica is. It sends each
replica what follows the commit point, which a member of *S* holds (I3).
A replica that does not hold the entry before an append answers with the
position of its log: where it begins and ends, as far as it is durable,
and the epoch of each run of entries in it. The last entry at which both
logs have the same epoch is the last that both hold, and the logs are
equal up to it (I2). The primary sends from there, a bounded number of
entries at a time. Where there is no such entry, or the primary has
trimmed the entries that the replica is to be sent next, it offers a
backfill (4.4).

Only entries that the primary has applied travel without their payload,
and only to a learner. An entry that is not committed yet always carries
it: G4 counts every replica that acknowledged the entry as holding the
data.

A fetched piece comes with the point up to which its sender had applied
the log. The replica takes the piece when it has itself applied up to that
point, and not before (G5): it keeps the piece and waits for its own log,
which gets there, since what the sender has applied is committed. And it
takes the piece only if it has applied no entry to it beyond that point:
such a piece is too old, and the replica asks again. What it takes is then
the piece exactly as its own log has it. No entry has to be told apart as
one that the piece reflects already, and the answer that there is no such
object needs no record of when that was so.

A piece could be too old every time, for an object that is written without
a pause. So a replica that has asked for pieces applies no entry until
they have come, and then only as far as each piece needs. The primary has
applied at least what any other replica knows to be committed, so a piece
of its is as of a point that the replica has not passed, and is not too
old; only pieces that pass each other on their way can be. Nobody waits
for what such a replica applies: reads are the primary's. A primary that
is missing an object (4.5) holds back nothing, for the reads are its own.
What a member gives it is too old until that member has applied what the
primary had, and no longer: the primary changes no part of a blob that it
is missing (G9).

What is fetched comes in pieces of a bounded size (9): no object is too
large for a message, or for one transaction of the store that takes it. A
replica asks for the piece that begins at a place in the object, a byte of
a blob or a key of a map, and is told with it where the next one begins, if
there is more. It asks the replica that gave it for that one, at once. The
store takes a piece that begins where the one before it ended. With the
first piece an object begins anew, whatever the store held of it, and with
the last it is whole.

Until then the store holds the object as far as it is filled: up to where
the next piece begins, as the entries leave it that the replica has
applied. Each piece is taken by the rule above, against a point of its own,
so the pieces of one object may be as of different points and from
different replicas: what the log does to the object between two of them it
does to the part that the store holds. A batch sets and deletes the keys
of a map, and a write to part of a blob, which a replica holds only if it
took it before the blob went missing (G9), changes the bytes that are
filled. The pieces that follow are as of that entry or a later one, and
bring the rest as it leaves it. An entry that the replica holds without
its bytes leaves nothing filled, and neither does damage (4.5), or a log
that begins again (4.4): the object begins anew with its first piece. How
far an object is filled the store knows, and the replica need not: when
the store does not take a piece, because it is too old or because the
store has not kept what came before it, the replica asks for the object
from its start. So it does after a restart.

A replica asks the others in turn: the primary, then the other members of
*S*, then the learners. Any of them may hold the object: what a store
holds whole is the object as committed entries left it, whoever leads. A
replica on a node that the map has down is not asked. One that does not
answer is asked once more, and then the next one is, for the piece that
is to come: what the store holds of the object it keeps. One whose piece was
too old is asked once more when it has had the time to apply what it
lacked, and then the next one is. One that is missing the object too says
so, and how far it has applied its log (4.6). When every replica has been
asked in vain, the object rests for as long as a slow replica is given
(9), and is then asked for again from the first. A replica that waits for
no piece any more applies what it held back: the pieces that it gives are
as old as what it has applied. When the group changes, by an epoch, by
another start of a replica, or by a node that the map has down or up, what
is missing is asked for at once and from the first: a replica that was not
asked may hold it.

A replica asks for a few objects at a time, and a node has no more than a
few under way over all its replicas (9), so that a store which returns with
many groups to fill leaves its links, and those of the primaries, to the
clients. A replica that is missing more asks when there is room again.

### 4.4 Backfill

A learner whose log cannot be joined to the primary's retained log is
filled by scanning: it is new, or its last entry is older than the
retained part, or the entry it holds where that part begins is another
one.

The primary offers the learner the point where its own log begins, with
the epoch of the entry there. The learner starts its log again at that
point: it drops the entries it holds and treats all the data it holds as
unscanned. From there on it receives the log as any learner does (4.3).

- **G10.** A backfilled log starts where the primary's does, and not
  later. The learner then knows every request the primary knows (3.7).
- **G11.** A learner takes the offer only if its log cannot be joined at
  that point: the point is beyond its last entry, or it holds another
  entry there. It never takes a point at or below the start of its own
  log. An offer that arrives late, or twice, would otherwise make it drop
  entries it has acknowledged. A learner that holds the entry at the point
  acknowledges up to there instead, and is sent what follows (4.2). It does
  so when its log is durable that far, and not before: told of less, the
  primary would make the same offer at once. One whose log begins after the
  point tells the primary where its log is, as it does of entries that it
  cannot join (4.3).

The learner then walks the group in hash order. It asks the primary, or
another replica that G12 allows, for the names and versions from its
cursor on. The sender gives as many as it likes, and says where it
stopped. The learner compares them with what it has once it has applied
its log as far as the sender had: it reads its own names from the cursor
on, and compares up to where the shorter of the two lists stops. What
differs it lists in its missing set by name: an object that the other has
at another version, or that only one of the two has. The cursor then moves
on, and what was listed is fetched as any missing object is (4.3); of an
object that the other no longer has, the fetch brings that there is none.
The learner sets the pace, and one that starts again goes on from its
cursor, which is persistent; the primary keeps nothing for it. A replica
that returns after a long outage with most of its data intact moves only
the difference. What lies ahead of the cursor is in its missing set (4.1)
without being listed there: an entry that replaces such an object whole,
or deletes it, is applied; any other is skipped once it is committed (G9)
and lists the object, which is then fetched at a version at least as new.

An object ahead of the cursor is listed before it is fetched, and not
fetched as it is, so that the fetch can be held against one entry: the
last that the learner applied when it listed the object, or a later one
that the object did not get (4.3). Unlisted, it could only be held against
the last entry that changed anything ahead of the cursor, and a delete
leaves nothing behind to tell that by.

- **G12.** A scan record or a fetched piece is taken only from a replica
  that had applied at least up to the point where the learner's log
  starts, only when the learner has applied as far as that replica had,
  and only if the learner has applied no entry to the object since (4.3).
  Equal versions show that the learner's copy is good only for data it has
  not recorded as lost (4.5): what is in its missing set by name is
  fetched.

The scan and the log are not put in order against each other. What keeps
an update from falling between the two is G12: the learner refuses a
record or a piece that is too old for its log, and asks again; one that
is ahead of its log it keeps until the log is there. That wait matters
where an object is deleted. A record from after the delete and a learner
that never had the object agree that there is none, while the learner's
log still has entries of the object to apply. At the end of the scan the
learner's missing set is explicit. When it has fetched what the set lists
it is complete, and can be promoted (4.1).

### 4.5 Local damage

When a replica loses data it held (a disk died, or a read failed its
checksum with no good local copy) the store records exactly which objects
and ranges are affected, in the same transaction that records the loss; see
[store.md](store.md#dead-disks-and-media-errors). They enter the missing
set, and the replica fetches them from the others (4.3). The replica stays
in sync throughout: its log is whole. A primary goes on serving what it
holds. A read of what it is missing is told to come again, and so is a
change of part of a blob that it is missing (G9).

A dead disk is therefore many media errors at once, and takes the same
path.

- **G9.** A replica that lists a blob as missing puts no entry in its log
  that changes part of the blob. The primary appends none, and tells the
  client to come again. Any other replica does not take one that it is
  sent, nor the entries after it, and its acknowledgement shows where it
  stopped; it fetches the blob first. An entry that is committed already
  is taken as it comes: nothing waits for the replica that takes it. So is
  an entry whose blob is unfound to the replica (4.6): no fetch brings the
  blob back, the entry changes nothing where the blob is missing, and a
  group that waited for it would wait for good. An entry that replaces a
  whole object, or sets or deletes map keys, needs no such step: applying
  it makes the replica complete for what it touches. The store tells the
  replica of a loss before the replica takes another entry
  ([store.md](store.md#the-seam-localstore)).

So when a write is committed, every replica that was counted for it holds
the whole object it touched, or has lost it since, or took the write when
the object was unfound to it. And no log holds an entry that its replica
could not apply when it took it, but for a blob that was unfound to it
then; which matters for the replica that leads next: it commits its whole
log (G8).

While a member of *S* fetches, the group commits nothing beyond that
entry. That lasts as long as one fetch does; a member that takes longer is
a slow replica (3.5). A primary that knew what its members are missing
could hold back the one write instead of the group. That is left for the
block device, which changes parts of blobs all the time.

### 4.6 Unfound objects

An object that no replica of the group holds is *unfound*. No replica sees
that. What a replica that is missing the object learns, by asking (4.3),
is that every other replica has answered that it is missing the object
too: the object is then unfound to it. Three rules keep that close to the
truth. A replica on a node that the map has down is not asked and may hold
the object, so while there is one the object is unfound to nobody. A
replica that has applied less of its log than the asking one had when it
began to ask may get the object back from an entry that lies between, one
that puts it: it is asked once more, and has not answered if it is behind
again. And a change of the group begins the asking anew.

A read of an object that is unfound to the primary fails with an error of
its own, and so do a change of part of it and a write with a precondition
on it (3.3). Until then the client is told to come again. An entry that
changes part of the object and waits to be committed is taken as it comes
by a replica to which the object is unfound, and changes nothing there
(G9). The object is there again when a client puts it, and gone when a
client deletes it, in either case without a precondition: that stands for
the operator's word that it is lost. A choice between deleting it and
going back to the newest version that any replica has is not built.

The word of the others is of a moment, and the error is no verdict. A
replica may get the object back after it has said that it is missing it:
as a piece that was on its way to it, from a replica that has lost the
object since, be that the very one that asks; or from a third, when it
asks again itself. And a store that was taken from the group while it was
down, and is added again with what it held, is asked first by the members
that have the newer map. The replica to which the object was unfound asks
again when it has rested (4.3), and has it then. Until then a read fails
that need not, and a member may hold an entry for a blob that it is
missing. That member is where a fault just after would have left it: it
is missing the blob, and fetches it as the entry leaves it. So nothing is
lost that the same faults could not have taken anyway.

A learner of a group with an unfound object does not become complete
(4.1), and stays a learner until the object is put or deleted. A store
that is down for good keeps what the others have lost from being unfound
until it is taken from the group (5).

### 4.7 Scrub

Later. bcachefs scrubs each store's data against its checksums. A cluster
scrub compares replicas: the primary and the members exchange digests of
names and versions over hash ranges, and of data on request.

## 5. Placement changes

The leader turns a new target into single steps, each a map command. A step
is made by whoever can tell that it is due:

1. The leader adds a store of the target as a learner, when the store is up,
   the group has a primary to fill it, and the group has no more than one
   replica beyond its copies.
2. The primary fills the learner (4.3 or 4.4), and proposes its promotion
   when the learner is complete (4.1).
3. A store to which the target gives more copies makes them, and proposes
   the higher count itself when they are on its disks. The proposal names
   the epoch at which the store was asked for them. A store that was asked
   for fewer since was asked at a later epoch, so that the map never counts
   a copy that is not there.
4. The leader removes a replica that the target does not name, and lowers
   the count of one to which it gives fewer, as soon as the group keeps the
   copies its pool wants without them, in sync and on stores that are up.
   A learner that the target no longer names goes at once.
5. A primary releases the group (P2) once a member that is to lead it
   before the primary is in sync and up, and the group has been as it is
   for a while. The leader names that member, as it does when a primary
   fails.

No step lowers the number of in-sync copies on stores that are up below
what the pool wants; only a failure does. Nor does a step take a member
from a group that would be left with fewer members in sync and up than its
pool's minimum (3.5): where stores keep several copies each, the copies of
a pool are on fewer stores than it commits with, and a store that drains
keeps its replica. The leader gives a store only a few groups to fill at a
time, and counts only those that have a primary to fill them. Recovery
traffic yields to client traffic.

A target names as many stores as the pool's minimum where there are that
many, whatever the pool keeps apart: two copies of a group go to one store
only when the group has the stores that it commits with. And no store is
counted for more copies of a group than it has disks for, or asked for
them. When a store is described anew with fewer disks, the map lowers what
it counts there and what the targets ask of it, in that command, and
placement has the copies made elsewhere.

A target also names the store, of those that it gives the group, that is
to lead it. That store leads the group before the others of the target,
and those before a member that the target does not keep. The leader goes
by this order among the members that are in sync and up when it names a
primary: for one that has failed, that has started again, or that has let
its group go. And a primary lets go (step 5) when a member that comes
before it is in sync and up, though not at once. The group has to have
been as it is for a while (9): since its epoch began, and since a member
of it last started again or was marked up. So a store that fails again
and again gets no group back while it does, and one that has started
again has its groups back when it has stayed up. Until it lets go, the
primary serves as before.

Placement has each store lead a share of a pool's groups that is its
share of the pool's copies. It names another store to lead a group only
for that, or when the store that leads it is to keep no copy of it.
Whether a store is up plays no part: one that fails moves nothing, and
is to lead its groups when it is back.

The leader reads the targets when it begins to lead, and after every
change that they depend on: a store that comes up, changes state or is
described anew, a node that is removed, a new pool or another policy for
one. It writes what it read into the map, a command's worth of targets at
a time (9). The targets that the map has are part of what a reading goes
by, so the leader reads once more when its own are there, and that reading
names nothing. What it has yet to write is void when something else
changes what the targets depend on, and it reads again. So the targets of
a pool are those of one reading, and not of several that each found a part
of the one before in the map: those name more copies and more primaries to
move.

A group whose in-sync copies are all on stores that are gone gets no
learner, since nobody could fill it: it stays as it is until one of them
returns, or an operator forces a learner in (3.5).

A store drops a replica that the map has taken from it, with all that it
holds of it: the group has its copies without it (step 4). The node asks
its store for that when it reads the map, and when it starts and finds in
the store what the map does not give it. A node acts on no map before the
one that holds its registration (2.4), and that one is newer than any which
gave it the replica. The store answers when the drop is durable, and says
nothing of the replica after that. Until it has answered the node makes no
replica of the group; one that the map gives it meanwhile is made then, and
is a learner that holds nothing.

## 6. Splitting a group

Designed for, not in the first version. A group is a hash range, so its two
halves already lie apart in every store. A split is one map command: the
group is replaced by two with the same replicas, in-sync set and primary.
The primary puts a marker entry in the log; entries after it belong to one
child or the other by hash, and each child continues with its own log. The
retained part of the parent's log is read through a hash filter when a
child recovers. Placement can then move the children apart.

## 7. Invariants

For the specification and the simulator's checkers.

- **I1.** At any instant at most one node serves a group.
- **I2.** Two entries with the same id are the same entry, and the logs
  before them are equal.
- **I3.** An entry at or below a commit point that was ever announced is in
  the log of every in-sync member of every later configuration.
- **I4.** Applied state is the committed prefix of the log, applied in
  order. Nothing uncommitted is applied.
- **I5.** The history of operations on each object is linearizable.
- **I6.** A request id takes effect at most once within the window.
- **I7.** An in-sync set is never empty, and a new primary was in sync in
  the configuration before.
- **I8.** A replica holds every object as the entries it has applied leave
  it, except those in its missing set.
- **I9.** A replica never returns data from its missing set.
- **I10.** Map epochs only increase, and every group change was made
  against the epoch it replaced. A group is at a new epoch whenever its
  replicas, its primary, its target or the minimum of its pool change.
- **I11.** A placement step does not lower the number of in-sync copies on
  nodes that are up.
- **I12.** When an entry is committed, at least the pool's minimum number
  of replicas hold it durably, with its payload.
- **I13.** The primary that the map names for a group is a node that the
  map says is up.
- **I14.** No member of an in-sync set is being backfilled.
- **I15.** When an entry that changes part of a blob is committed, every
  replica that was counted for it is complete for the blob, or has lost it
  since it took the entry, or took the entry when the blob was unfound to
  it (4.6).
- **I16.** An in-sync set is never smaller than its pool's minimum. Only a
  node that goes down takes a group below that many members in sync and
  up, or further below.
- **I17.** Within an epoch of a group, a change that its primary may ask
  for (3.5) and that the map would make stays one that the map makes.

## 8. Messages

| Message | From, to | Content |
|---|---|---|
| Raft messages | nodes | The authority's log: replicated among the voters, and sent by the leader to every other node of the map. |
| Heartbeat, acknowledgement | node, leader | L1 to L3. |
| Map request, map | client, any node | The epoch of the client's map; the epoch of the node's, and that map when it is the newer. |
| Request, reply | client, primary | An operation on an object of a pool, under its request id, a write with its precondition if it has one; its result, which for such a write may be that the precondition did not hold (3.3), or why there is none: "not the primary" with the epoch of the node's map, busy, below the minimum, too large, or unfound (4.6). |
| Append, acknowledgement | primary, replica | Entries, the entry before them, the commit point; how far the log is durable and equal to the primary's (G3), the commit point that the replica knows (3.3), and whether the replica is complete as that log leaves it (4.1). |
| Log position | replica, primary | In answer to an append that the replica cannot take: where its log begins and ends, as far as it is durable, and the epoch of each run of entries in it (4.3). |
| Log tail | primary, learner | An append of entries that the primary has applied, without their payload (4.3). |
| Backfill offer | primary, learner | Where the primary's log begins, and the epoch of the entry there (4.4). |
| Scan request, records | learner, replica | Where to begin among the hashes; the names and versions from there on, where the sender stopped, and how far it has applied (4.4, G12). |
| Fetch, piece | replica, replica | An object, and where in it the piece is to begin; a bounded part of the object from there at its version, where the next piece begins if there is more, and how far the sender has applied, or that the sender is missing the object too (4.3, G5, G12, 4.6). |
| Admin | CLI, any node | Forwarded to the leader. |

Every message carries the cluster id, the sender's node id and incarnation,
and its map epoch. Encodings are versioned and nodes announce the range they
speak, so that a cluster can be upgraded one node at a time.

## 9. Parameters

Defaults to start the simulation with; none is settled.

| Parameter | Default | Meaning |
|---|---|---|
| *h* | 1 s | Heartbeat interval. |
| *D* | 4 s | Lease length. |
| *rho* | 5 % | Bound on clock rate error. |
| *W* | about 5.5 s | Wait before a node is marked down. |
| Slow replica | 5 s | Before a primary asks to shrink, and before a replica asks again for what every other replica was asked for in vain (4.3). |
| Steady | 1 min | For how long a group has been as it is before its primary lets it go to a member that is to lead it sooner (5). |
| Down to out | 10 min | Before a down store's replicas are rebuilt elsewhere. |
| Retry limit | 1 min | How long a client repeats a request. A connection that is silent for half of it is given up, and a node that did nothing for half of it was stopped (3.7). |
| Log retention | 10 000 entries per group, and none younger than twice the retry limit | For recovery from the log; the floor is for request ids (3.7). |
| Objects under way | 4 for a replica, 16 for a node | Missing objects that are asked for and have yet to come (4.3). |
| Piece | 1 MiB | The most that a replica gives of an object at a time: bytes of a blob, or keys of a map with their values, and of those one key at the least (4.3). |
| Changes in a command | 256 | About how many the leader of the authority puts into one entry of its log: its own, and then what others ask for (2.2, 5). |
| Groups per pool | 256 | Fixed at creation in the first version. |
| Minimum in sync | 1 of 2, 2 of 3 | The stores that hold a write, at the least, when it is acknowledged. With fewer in sync and up a group commits nothing, and neither a shrink nor placement leaves fewer. The operator's to change (3.5). |

## 10. Open points

- **Partial partitions.** A primary the authority can reach but its
  replicas or its clients cannot. The first version lets the primary shrink
  its set and waits for the operator otherwise. Later the authority can
  weigh reports from the other members.
- **Early promotion.** A learner whose missing set is explicit could be
  taken into *S* before it is complete (4.1) where the group cannot commit
  without it: fewer members than the minimum are up. That is the rule of
  3.5 for taking a member out, the other way round. It makes members that
  lack objects an everyday state: a write to part of a blob waits until
  every member has fetched the blob (G9), a primary may be asked for what
  it has yet to fetch, and whoever moves copies has to know which members
  are complete. To be tried with local damage (4.5), which makes such
  members anyway.
- **Replicas that are dropped.** A store drops what the map has taken from
  it as soon as it reads of that (5), also when the group has lost copies
  since. To a group whose members are gone for good such a replica could be
  the best that is left (3.5). Keeping it until the group is whole again
  takes a replica that stops and may run again, and an order between what
  the store still answers to the first and to the second; and it wants a
  rule for what is worth keeping, which the part that a learner holds is
  not.
- **Entries for an unfound blob.** An entry that changes part of a blob
  which becomes unfound while the entry waits is committed, changes
  nothing, and its client is told that it was written (G9, 4.6). A primary
  that cut its log back to before such an entry and let its group go would
  leave G9 without the exception, and no write acknowledged that is void.
  What it has appended itself and not committed it may drop. Of an entry
  from an earlier epoch it would have to know that a member does not hold
  it.
- **Reads at other replicas.** Blobs that are never rewritten, as S3 data
  is, could be read from any complete replica.
- **Map deltas.** A client whose map is old is sent the whole map. A node
  has the authority's log, and could send what changed since the epoch
  that the client has.
- **Reads below the minimum.** A primary that also led the configuration
  before, in the same incarnation, knows the group's commit point and could
  go on answering reads while its own entries wait. The first version does
  not.
- **Request ids without a clock.** That a request is done once rests on how
  long a copy of it can be on its way (3.7). A request that named the last
  entry of the group which its client has seen would let a primary refuse
  what its table no longer covers, where it now takes the request for a new
  one: the bound would cost an answer then, and not a second write.
- **Transactions across objects.** Not needed by S3 or the block device. A
  POSIX front end will want them, at least within a group.
- **Pauses.** A node that is stopped and resumed (a stalled virtual machine)
  must see the time that passed. The lease clock has to be one that keeps
  counting, and a reply is checked against the lease after the data is read.
  The requests that waited for it are those of 3.7. A node that runs but
  reads late what arrived in time, because it has more to do than it can,
  is not told apart from a slow network there: the limit on both is the
  shell's to keep.
