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
changes, and thirteen minutes:

    cargo mutants --config cluster/rules/mutants.toml \
        -p bcachefs-cluster-core -j 12 -o /tmp/mutants

It works on copies of the tree and leaves the tree alone. The run is
good when it counts no change as missed: its last line names none, and
`missed.txt` in `/tmp/mutants/mutants.out` is empty. The exit status
does not tell. Nearly thirty changes end in a timeout, because under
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

| Table | Rules | Noticed with `--sim` |
|---|---|---|
| authority.json | 90 | 51 |
| client.json | 15 | 7 |
| group.json | 237 | 102 |
| map.json | 98 | 68 |
| model.json | 66 | 42 |
| node.json | 49 | 28 |
| placement.json | 48 | 21 |
| raft.json | 48 | 21 |
| voters.json | 19 | 9 |

As of 2026-12-26, when phase 2 ended. The unit tests catch every rule,
and that is kept: a rule comes with a test that catches it. What a
simulator notices is not kept, since it measures the simulator rather
than sets a bar: 349 of the 670 that day.

The tables of the authority, of placement and of the voters are run
against the random runs of the authority's simulator and the scenarios
of the operator, Raft's against its random runs and its scenario, and
the map's against its random runs. The voters and the targets are
chosen by functions that the simulator of the authority asks too, so
its runs notice a wrong choice only when the cluster then fails to
settle; the scenarios, which say where the votes and the copies are to
be, notice some more.

The tables of the group, the client, the node and the store in memory
are run against the simulator of the cluster: its random runs over five
thousand seeds, and then all its tests over two hundred. Much of what
it does not notice only costs time or messages. Other rules stand
behind a second rule: a read passes the lease when it is taken and when
it is answered, and the simulator notices a stale read only with both
checks taken out. No run has a group with fewer members in sync than
its pool asks for, since no member is taken out of one that needs it,
so what such a group may not do is left to the unit tests.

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
compiles, and that a test can fail on. With `--sim` it can also be the
machine. Under a broken rule the runs can be slow: two rules, one of
Raft and one of the group, take four or five minutes to fail when the
machine does nothing else, and on a busy one more than the ten that the
script gives a rule. `--timeout` gives it longer.

A commit that changes a file here changes nothing else, so that the
directory can be left out of a series without a commit of the code
being touched.
