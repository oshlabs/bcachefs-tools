#!/bin/sh
# Checks the specification. README.md says what each part shows.
#
#   ./check.sh        types, scenarios, and simulation of every bound
#   ./check.sh all    also every flaw of the group model, and Apalache
#
# RUNS and FLAW_RUNS set how many runs the simulator tries.
set -eu
cd "$(dirname "$0")"

quint=node_modules/.bin/quint
[ -x "$quint" ] || npm ci --silent

runs=${RUNS:-20000}
flaw_runs=${FLAW_RUNS:-1000000}
failed=0

# expect WHAT COMMAND...: the command succeeds.
expect() {
    what=$1
    shift
    if out=$("$@" 2>&1); then
        echo "ok      $what"
    else
        echo "FAILED  $what"
        echo "$out" | tail -n 20
        failed=1
    fi
}

# holds MODULE STEP STEPS [quint options]: no run breaks an invariant.
holds() {
    module=$1 step=$2 steps=$3
    shift 3
    expect "$module: $runs runs of $steps steps" \
        "$quint" run models.qnt --main="$module" --step="$step" \
        --max-steps="$steps" --max-samples="$runs" "$@"
}

# breaks MODULE FLAW STEP STEPS: some run breaks an invariant.
breaks() {
    module=$1 flaw=$2 step=$3 steps=$4
    sed "s/Flaws = Set()/Flaws = Set(\"$flaw\")/" models.qnt > _flawed.qnt
    if out=$("$quint" run _flawed.qnt --main="$module" --step="$step" \
            --max-steps="$steps" --max-samples="$flaw_runs" 2>&1); then
        echo "FAILED  $module with $flaw: no run broke an invariant"
        failed=1
    else
        broken=$(echo "$out" | sed -n 's/^  [^ ]* \([A-Za-z]*\)$/\1/p')
        if [ -n "$broken" ]; then
            echo "ok      $module with $flaw breaks:" $broken
        else
            echo "FAILED  $module with $flaw"
            echo "$out" | tail -n 20
            failed=1
        fi
    fi
    rm -f _flawed.qnt
}

expect "types" "$quint" typecheck models.qnt
for module in three fill gone; do
    expect "$module: the scenarios" \
        "$quint" test models.qnt --main=$module --max-samples=20
done

holds three calm 120
holds two calm 120
holds grow calm 120
holds fill calm 120
holds gone calm 120
holds groups calm 120
# A primary that writes without a lease can be marked down while it works,
# so inSyncAreUp is not expected of it.
holds clockless calm 120 --invariants oneServes logsMatch committedStays \
    keepsCommitted appliedIsCommitted servesAllCommitted requestOnce \
    inSyncSets objectsRight epochsGrow placementKeepsCopies \
    committedIsDurable repliedIsCommitted inSyncAreFilled partsMeetWholes

holds leases step 60
breaks leasesShortWait none step 60
for flaw in unconfirmed acks-while-pending hasty-leader; do
    breaks leases $flaw step 60
done

if [ "${1:-}" = all ]; then
    # Each flaw in the bound where the simulator reaches it soonest.
    for flaw in ack-log-end old-epoch uncounted commit-below serve-early \
            reply-early retry lease fence drop-last down-same-epoch \
            promote-down stale-proposal propose-early propose-behind \
            strip-any remove-needed; do
        breaks three $flaw calm 120
    done
    for flaw in unflushed resume; do
        breaks two $flaw calm 120
    done
    for flaw in fetch-ahead fetch-old fetch-missing take-short write-short; do
        breaks grow $flaw calm 120
    done
    for flaw in trim-unapplied trim-early base-late base-uncommitted \
            adopt-any scan-behind confirm-any confirm-missing \
            promote-scanning; do
        breaks fill $flaw calm 120
    done
    breaks gone confirm-ahead calm 120

    # Apalache. The java on the path has to be Java 17 or later.
    expect "leasesSmall: every execution of 12 steps" \
        "$quint" verify models.qnt --main=leasesSmall --max-steps=12
fi

exit $failed
