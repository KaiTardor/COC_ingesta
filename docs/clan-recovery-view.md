# ClanReport recovery status view (contract)

The recovery queue lives in Databricks `control`. It is deliberately not
part of the Bronze/Silver/Gold dbt models, so it reaches ClanReport through
an explicit public export instead of the Gold snapshot.

## Producer (COC_ingesta, implemented)

`python -m scripts.tracking.export_recovery --out recovery.json`

Writes only the public projection (`scripts/tracking/recovery_requests.py`
`PUBLIC_COLUMNS`): `clan_tag`, `recovery_status`, `months_from`,
`months_to`, `last_recovered_month`, `updated_at`, plus `lookback_months`
and a note. It never exports `run_id`, attempt counters, claim data or
error messages.

The window (`COC_RECOVERY_LOOKBACK_MONTHS`, default 3, range 1..24) is the
recent automatic recovery window. It is not the complete historical
dataset shown in ClanReport, and `recovery_status` never claims complete
coverage when the warlog does not reach the start of a month
(`partial`).

## Consumer patch (COC_App, not applied)

COC_App is a separate repository currently checked out on
`experiment/web-serving-poc`; its test suite cannot run in this
environment (missing dependencies), so the patch is documented here for
review instead of pushed untested.

In `web/public_views.py`:

```python
def build_views(snapshot, blobs, legacy=False, recovery=None):
    ...
    if recovery:
        index("clan-recovery", (
            (row["clan_tag"], {
                "status": row["recovery_status"],
                "months_from": row["months_from"],
                "months_to": row["months_to"],
                "last_recovered_month": row["last_recovered_month"],
                "updated_at": row["updated_at"],
            })
            for row in recovery.get("rows", [])
        ), 16)
        single("clan-recovery-note", {
            "lookback_months": recovery.get("lookback_months"),
            "note": recovery.get("note"),
        })
    return public


def extend(root, snapshot_id, source, target, retain_layout=None,
           legacy=False, recovery=None):
    ...
    manifest["public_views"] = build_views(snapshot, blobs, legacy, recovery)
```

and in the CLI:

```python
parser.add_argument("--recovery", type=Path)
...
recovery = load(args.recovery) if args.recovery else None
print(extend(args.root, args.snapshot_id, args.base, args.out,
             args.retain_layout, args.phase5_layout, recovery))
```

The frontend reads `views/clan-recovery` lazily in the clan profile
(same index contract as `clan-normal`); no recovery data is embedded in
`global.json`.
