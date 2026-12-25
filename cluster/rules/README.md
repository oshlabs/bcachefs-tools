# Broken rules

A test that passes shows little if it could not fail. So the code of
`cluster/core` is changed, one place at a time, into code that breaks a
rule, and the tests are run: they have to fail every time. A tool makes
the changes that need no knowledge of the code. The tables here hold
changes that were written by hand, one for a rule.

## The tool

[cargo-mutants](https://mutants.rs) changes what can be changed without
knowing the code: one operator for another, the body of a function for a
value, a field or a match arm left out. Of the core that is some 2000
changes, and eleven minutes:

    cargo mutants --config cluster/rules/mutants.toml \
        -p bcachefs-cluster-core -j 12 -o /tmp/mutants

It works on copies of the tree and leaves the tree alone. The run is
good when it counts no change as missed: its last line names none, and
`missed.txt` in `/tmp/mutants/mutants.out` is empty. The exit status
does not tell. Some two dozen changes end in a timeout, because under
them a loop does not end or a test runs for too long, and for those the
tool exits with 3 whether it missed a change or not.

A change that is missed is a rule without a test, and gets one; or it
breaks no rule, and goes into `mutants.toml` with the reason. Version
27.1 does not apply that list to a field that it leaves out of a struct
expression: such a change wants a test, or an expression that does not
name the field.

## The tables

Each table lists rules of one core, and for each rule a change to the
code that breaks it. `break.py` makes the changes one at a time and
runs the tests:

    cluster/rules/break.py cluster/rules/authority.json
    cluster/rules/break.py --sim cluster/rules/authority.json
    cluster/rules/break.py -k 'L[1-4]:' cluster/rules/authority.json

The first runs the unit tests of the core. The second runs its simulator
over five thousand seeds, which is not expected to catch every rule: it
shows what the simulator can see, and
[verification.md](../../doc/cluster/verification.md) says what it cannot.

The script edits the files of the tree it is run in, from the top of
it, and puts them back. Run it in a checkout of its own
(`git worktree add`): a run that is killed then leaves no broken rule
in the tree that is worked in.

| Table | Rules |
|---|---|
| authority.json | 90 |
| client.json | 15 |
| group.json | 237 |
| map.json | 98 |
| model.json | 66 |
| node.json | 49 |
| placement.json | 48 |
| raft.json | 48 |
| voters.json | 19 |

As of 2026-12-25. The unit tests catch every rule, and that is kept: a
rule comes with a test that catches it. What a simulator notices is not
kept, since it measures the simulator rather than sets a bar: of 236
rules that the simulators were run against before the tables were cut,
they noticed 140. The voters and the targets are chosen by functions
that the simulator of the authority asks too, so its runs notice a wrong
choice only when the cluster then fails to settle; the scenarios, which
say where the votes and the copies are to be, notice some more.

The tables of the group, the client, the node and the store in memory
are run against the simulator of the cluster: its random runs over five
thousand seeds, and then those and its three scenarios over two hundred.
It noticed 35 rules of the group, 6 of the client, 16 of the node and 6
of the store. Of the 43 of the first three that it did not notice,
nearly half only cost time or messages. Others stand behind a second
rule: a read passes the lease when it is taken and when it is answered,
and the simulator notices a stale read only with both checks taken out.
No run has a group with fewer members in sync than its pool asks for,
since no member is taken out of one that needs it, so what such a group
may not do is left to the unit tests. It holds what its stores answer
against a store of the same code, so of their rules it sees those of
flush and crash.

Those counts are of the tables as they were before a replica that
returns was brought up to date: the group had 67 rules then, the node
21 and the store 36. The rules written since, of the log that is sent
from where it joins, of the pieces, of the promotion, of the logs that
are kept short, of the backfill, of the drop and of the room that a
node has for pieces, have yet to be run against the simulator. That is
done when the phase ends.

## What is left to the tool

A rule has no line in a table when the tool does the same work: it
changes the same piece of code as the edit would, the same operator or
the same field, and the same tests fail on both. 57 rules of 256 went
out that way when the tables were cut, and the commit that took them out
says how that was measured.

Most of the rules that stayed, and of those written since, are of kinds
that the tool does not make: a statement taken out, a value in the place
of another, half of a condition dropped. That is how most rules of a
protocol are broken: a term that is not persisted, a lease that runs
from the wrong moment, a refusal that is not made.

## Keeping them

Both are run when a phase that changed a core ends; the tool is quick
enough to run after any change to one.

A rule that is new in a core comes with a unit test that fails when the
rule is broken. It gets a line in its table unless the tool has a
change for it, as above: `cargo mutants --list -f cluster/core/map.rs`,
with the options above, names the changes that the tool has for a file.

An edit names its place by the text that is there, once in its file. A
change to a core can so make a table stale; the script says which rule
no longer finds its place, before it runs anything.

A rule that the script calls "does not build" or "does not end" is a
fault of the table, not of the tests: the edit is to be one that
compiles, and that a test can fail on.

A commit that changes a file here changes nothing else, so that the
directory can be left out of a series without a commit of the code
being touched.
