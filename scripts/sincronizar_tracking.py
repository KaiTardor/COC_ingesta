
#!/usr/bin/env python3
"""Sincroniza la población de clanes monitorizados."""

import argparse
import re

from scripts.gestionar_tracking import (
    CATALOG,
    execute_sql,
)


MIN_WARS = 5
ACTIVITY_WINDOW_DAYS = 30
TRACKING_DAYS = 60


def build_source():
    if not re.fullmatch(
        r"[A-Za-z_][A-Za-z0-9_]*",
        CATALOG,
    ):
        raise ValueError("Catálogo no válido")

    return f"""
        with clans as (
            select
                id_clan,
                clan_tag
            from {CATALOG}.silver.clans
        ),

        cwl_clans as (
            select distinct
                id_clan
            from {CATALOG}.silver.group_clans
        ),

        war_sides as (
            select
                id_normal_war,
                id_clan_a as id_clan,
                end_time_utc
            from {CATALOG}.silver.normal_wars

            union all

            select
                id_normal_war,
                id_clan_b as id_clan,
                end_time_utc
            from {CATALOG}.silver.normal_wars
        ),

        activity as (
            select
                id_clan,
                max(end_time_utc) as last_activity_at,

                count(distinct case
                    when end_time_utc >=
                        current_timestamp()
                        - interval {ACTIVITY_WINDOW_DAYS} days
                    then id_normal_war
                end) as wars_last_30d

            from war_sides
            where end_time_utc <= current_timestamp()
            group by id_clan
        ),

        coverage as (
            select
                id_clan,
                status,
                fetched_at_utc,
                last_success_at_utc
            from {CATALOG}.silver.normal_war_coverage

            qualify row_number() over (
                partition by id_clan
                order by
                    fetched_at_utc desc nulls last,
                    season desc
            ) = 1
        ),

        observations as (
            select
                c.clan_tag,

                case
                    when cw.id_clan is not null then 'CWL'
                    when a.id_clan is not null then 'WAR'
                    else 'HISTORICAL'
                end as discovery_source,

                a.last_activity_at,

                coalesce(
                    a.wars_last_30d,
                    0
                ) as wars_last_30d,

                v.status as coverage_status,
                v.fetched_at_utc as coverage_attempt_at,
                v.last_success_at_utc as coverage_success_at

            from clans c

            left join activity a
                on c.id_clan = a.id_clan

            left join coverage v
                on c.id_clan = v.id_clan

            left join cwl_clans cw
                on c.id_clan = cw.id_clan
        ),

        tracking as (
            select
                o.*,

                t.clan_tag is not null as already_registered,

                t.tracking_status as previous_status,
                t.priority as previous_priority,
                t.tracking_until as previous_tracking_until,
                t.last_activity_at as previous_activity_at,

                coalesce(
                    t.manual_tracking,
                    false
                ) as manual_tracking,

                greatest(
                    o.last_activity_at,
                    t.last_activity_at
                ) as latest_activity_at,

                case
                    when t.warlog_last_attempt_at is not null
                        and (
                            o.coverage_attempt_at is null
                            or t.warlog_last_attempt_at >=
                                o.coverage_attempt_at
                        )
                    then t.warlog_last_status
                    else o.coverage_status
                end as effective_warlog_status

            from observations o

            left join {CATALOG}.control.clan_tracking t
                on o.clan_tag = t.clan_tag
        ),

        decisions as (
            select
                *,

                case
                    when manual_tracking
                        then 'ACTIVE'

                    when previous_status = 'ACTIVE'
                        and previous_tracking_until >
                            current_timestamp()
                        then 'ACTIVE'

                    when previous_status = 'ACTIVE'
                        and latest_activity_at >=
                            current_timestamp()
                            - interval {TRACKING_DAYS} days
                        then 'ACTIVE'

                    when effective_warlog_status = 'ok'
                        and wars_last_30d >= {MIN_WARS}
                        then 'ACTIVE'

                    when previous_status in (
                        'ACTIVE',
                        'SUSPENDED'
                    )
                        then 'SUSPENDED'

                    else 'CANDIDATE'
                end as next_status

            from tracking
        ),

        planned as (
            select
                *,

                case
                    when manual_tracking then 1

                    when next_status = 'ACTIVE'
                        and previous_priority = 1
                        and previous_tracking_until >
                            current_timestamp()
                        then 1

                    when next_status = 'ACTIVE'
                        then 2

                    else 3
                end as next_priority,

                case
                    when manual_tracking then null

                    when next_status <> 'ACTIVE'
                        then previous_tracking_until

                    when previous_status is null
                        or previous_status <> 'ACTIVE'
                        then current_timestamp()
                            + interval {TRACKING_DAYS} days

                    else greatest(
                        previous_tracking_until,

                        latest_activity_at
                            + interval {TRACKING_DAYS} days
                    )
                end as next_tracking_until

            from decisions
        ),

        changes as (
            select
                *,

                case
                    when not already_registered
                        then 'INSERT'

                    when previous_status <> next_status
                        then 'CHANGE_STATUS'

                    when not (
                        previous_activity_at
                        <=> latest_activity_at
                    )
                        then 'UPDATE'

                    when not (
                        previous_tracking_until
                        <=> next_tracking_until
                    )
                        then 'UPDATE'

                    when previous_priority <> next_priority
                        then 'UPDATE'

                    else 'UNCHANGED'
                end as action

            from planned
        )

        select *
        from changes
    """


def inspect_tracking():
    source = build_source()

    statement = f"""
        select
            action,
            previous_status,
            next_status,
            count(*) as total_clans

        from (
            {source}
        ) as changes

        group by
            action,
            previous_status,
            next_status

        order by
            action,
            previous_status,
            next_status
    """

    rows = execute_sql(statement)

    print(
        "Acción | Estado anterior | "
        "Estado nuevo | Clanes"
    )

    for row in rows:
        print(
            " | ".join(
                str(value)
                for value in row
            )
        )


def synchronize_tracking():
    source = build_source()

    statement = f"""
        merge into
            {CATALOG}.control.clan_tracking t

        using (
            {source}
        ) s

        on t.clan_tag = s.clan_tag

        when matched
            and s.action <> 'UNCHANGED'

        then update set

            tracking_status =
                s.next_status,

            priority =
                s.next_priority,

            last_activity_at =
                s.latest_activity_at,

            last_seen_at = greatest(
                t.last_seen_at,
                s.latest_activity_at
            ),

            tracking_until =
                s.next_tracking_until,

            warlog_next_fetch_at = case
                when s.next_status = 'ACTIVE'
                    and s.previous_status <> 'ACTIVE'
                then greatest(
                    current_timestamp(),
                    t.warlog_next_fetch_at
                )

                else t.warlog_next_fetch_at
            end,

            currentwar_next_fetch_at = case
                when s.next_status = 'ACTIVE'
                    and s.previous_status <> 'ACTIVE'
                then greatest(
                    current_timestamp(),
                    t.currentwar_next_fetch_at
                )

                else t.currentwar_next_fetch_at
            end,

            updated_at =
                current_timestamp()

        when not matched then insert (
            clan_tag,
            tracking_status,
            priority,
            discovery_source,
            first_seen_at,
            last_seen_at,
            last_activity_at,
            tracking_until,
            manual_tracking,
            warlog_last_attempt_at,
            warlog_last_success_at,
            warlog_last_status,
            warlog_next_fetch_at,
            currentwar_next_fetch_at,
            updated_at
        )

        values (
            s.clan_tag,
            s.next_status,
            s.next_priority,
            s.discovery_source,
            current_timestamp(),
            current_timestamp(),
            s.latest_activity_at,
            s.next_tracking_until,
            false,
            s.coverage_attempt_at,
            s.coverage_success_at,
            s.coverage_status,

            case
                when s.next_status = 'ACTIVE'
                then current_timestamp()
            end,

            case
                when s.next_status = 'ACTIVE'
                then current_timestamp()
            end,

            current_timestamp()
        )
    """

    result = execute_sql(statement)

    print("Resultado MERGE:", result)


def main():
    parser = argparse.ArgumentParser(
        description=__doc__
    )

    parser.add_argument(
        "--execute",
        action="store_true",
    )

    args = parser.parse_args()

    try:
        if args.execute:
            synchronize_tracking()

        else:
            inspect_tracking()

            print(
                "Modo inspección. "
                "No se ha modificado Databricks."
            )

    except Exception as error:
        parser.exit(
            1,
            f"Error sincronizando tracking: {error}\n",
        )


if __name__ == "__main__":
    main()
