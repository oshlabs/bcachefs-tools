# Broken rules

A test that passes shows little if it could not fail. Each table here
lists rules of one core in `cluster/core`, and for each rule a change to
the code that breaks it. `break.py` makes the changes one at a time and
runs the tests, which have to fail every time.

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

| Table | Rules | Unit tests catch | The simulator notices |
|---|---|---|---|
| authority.json | 105 | 105 | 47 of the first 90 |
| map.json | 66 | 66 | 52 of the first 63 |
| voters.json | 25 | 25 | 9 |
| raft.json | 26 | 26 | 15 of the first 25 |
| placement.json | 34 | 34 | 17 of the first 33 |

As of 2026-12-22. The column of the unit tests is kept: a rule comes with
a test that catches it. The column of the simulator is not: it was taken
once for each table, when the table had the rules that it names, and it
measures the simulator rather than sets a bar. The voters and the targets
are chosen by functions that the simulator of the authority asks too, so
its runs notice a wrong choice only when the cluster then fails to settle;
the scenarios, which say where the votes and the copies are to be, notice
some more.

## Keeping the tables

An edit names its place by the text that is there, once in its file. A
change to a core can so make a table stale; the script says which rule
no longer finds its place, before it runs anything. A rule that is new
in a core wants a line in its table, and a unit test that fails when
the line is applied.

A rule that the script calls "does not build" or "does not end" is a
fault of the table, not of the tests: the edit is to be one that
compiles, and that a test can fail on.

A commit that changes a file here changes nothing else, so that the
directory can be left out of a series without a commit of the code
being touched.
