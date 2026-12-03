//! Time-partition window planning for the partitioned hot tables (⑥ §2.5 `lock:partition-maint`).
//!
//! The functions here are pure: given an instant they produce the partition names, bounds and
//! `CREATE TABLE ... PARTITION OF` statements that the migrations pre-create. Keeping the window and
//! naming rules database-free makes them unit-testable, while [`super::pg::maintain_partitions`] only
//! executes the generated plan.
//!
//! Why this exists: migrations run once per deployment, so the partitions they pre-create only cover
//! the window around the migration date. A long-running node eventually leaves that window and every
//! `audit_log` insert fails with `no partition of relation "audit_log" found for row` (same for
//! `metric_snapshot`). The maintainer re-derives the window from "now" at startup and daily, so the
//! covered span always slides forward. The DDL is `CREATE TABLE IF NOT EXISTS ... PARTITION OF` with the
//! migration's names/bounds, so partitions the migration already created are skipped (no duplicate or
//! overlapping relations, even on a fresh database).

use chrono::{DateTime, Datelike, Duration, NaiveDate, Utc};

/// `audit_log` history kept pre-created: the current ISO week minus two weeks (audit reads look back).
pub const AUDIT_WEEKS_BEFORE: i64 = 2;
/// `audit_log` future kept pre-created: the current ISO week plus four weeks.
pub const AUDIT_WEEKS_AFTER: i64 = 4;
/// `metric_snapshot` history kept pre-created: yesterday (the console still reads the previous day).
pub const METRIC_DAYS_BEFORE: i64 = 1;
/// `metric_snapshot` future kept pre-created: seven days (one daily partition is far below the 30-day
/// online retention, so the "drop partitions older than retention" job keeps working).
pub const METRIC_DAYS_AFTER: i64 = 7;

/// One `CREATE TABLE ... PARTITION OF` statement: the partition name plus its half-open time range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionSpec {
    /// Parent partitioned table (`audit_log` / `metric_snapshot`).
    pub table: &'static str,
    /// Partition relation name (same convention as the migrations).
    pub name: String,
    /// Lower bound, inclusive.
    pub from: NaiveDate,
    /// Upper bound, exclusive.
    pub to: NaiveDate,
}

impl PartitionSpec {
    /// The idempotent DDL executed by the maintainer.
    ///
    /// The shape matches the migration (`migrations/0003_audit_metrics.sql`): same partition name,
    /// same half-open date range, so the statement is a no-op when the partition already exists.
    /// Names are generated from integers only (`audit_log_y{IYYY}w{IW}` /
    /// `metric_snapshot_y{YYYY}m{MM}d{DD}`), never from user input, so they can be interpolated
    /// directly (the migration's `format('%I')` quoting is unnecessary for these identifiers).
    pub fn create_sql(&self) -> String {
        format!(
            "create table if not exists {} partition of {} for values from ('{}') to ('{}')",
            self.name,
            self.table,
            self.from.format("%Y-%m-%d"),
            self.to.format("%Y-%m-%d")
        )
    }
}

/// `audit_log` weekly partitions: **current ISO week − 2 … + 4**, seven partitions (inclusive).
///
/// Names follow the migration: `audit_log_y<IYYY>w<IW>`, i.e. the **ISO week-year** (a January 1st
/// may belong to the previous year's week 52/53) and a zero-padded two-digit week number. Bounds are
/// Monday..next-Monday, matching PostgreSQL's `date_trunc('week', ...)` (the node's PG session runs
/// in UTC, as do the deployments).
pub fn audit_log_partitions(now: DateTime<Utc>) -> Vec<PartitionSpec> {
    let today = now.date_naive();
    let week_start = today - Duration::days(i64::from(today.weekday().num_days_from_monday()));
    (-AUDIT_WEEKS_BEFORE..=AUDIT_WEEKS_AFTER)
        .map(|offset| {
            let from = week_start + Duration::weeks(offset);
            let to = from + Duration::weeks(1);
            let iso = from.iso_week();
            PartitionSpec {
                table: "audit_log",
                name: format!("audit_log_y{:04}w{:02}", iso.year(), iso.week()),
                from,
                to,
            }
        })
        .collect()
}

/// `metric_snapshot` daily partitions: **yesterday … + 7 days**, nine partitions (inclusive).
///
/// Names follow the migration: `metric_snapshot_y{YYYY}m{MM}d{DD}` (calendar year/month/day, all
/// zero-padded). Bounds are midnight..next midnight.
pub fn metric_snapshot_partitions(now: DateTime<Utc>) -> Vec<PartitionSpec> {
    let today = now.date_naive();
    (-METRIC_DAYS_BEFORE..=METRIC_DAYS_AFTER)
        .map(|offset| {
            let from = today + Duration::days(offset);
            let to = from + Duration::days(1);
            PartitionSpec {
                table: "metric_snapshot",
                name: format!(
                    "metric_snapshot_y{:04}m{:02}d{:02}",
                    from.year(),
                    from.month(),
                    from.day()
                ),
                from,
                to,
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    /// 10:00 UTC on the given calendar day (well inside the day, far from a week boundary).
    fn at(year: i32, month: u32, day: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(year, month, day, 10, 0, 0).unwrap()
    }

    fn date(year: i32, month: u32, day: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(year, month, day).unwrap()
    }

    #[test]
    fn audit_log_window_slides_with_the_iso_week() {
        // 2026-12-03 is a Thursday in ISO week 2026-W49.
        let plan = audit_log_partitions(at(2026, 12, 3));
        assert_eq!(plan.len(), 7, "current week -2 … +4 is seven partitions");

        let names: Vec<&str> = plan.iter().map(|p| p.name.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "audit_log_y2026w47",
                "audit_log_y2026w48",
                "audit_log_y2026w49",
                "audit_log_y2026w50",
                "audit_log_y2026w51",
                "audit_log_y2026w52",
                "audit_log_y2026w53",
            ]
        );

        let first = &plan[0];
        assert_eq!(
            (first.from, first.to),
            (date(2026, 11, 16), date(2026, 11, 23))
        );

        // The current week is the middle window, not the first partition.
        let current = &plan[AUDIT_WEEKS_BEFORE as usize];
        assert_eq!(current.name, "audit_log_y2026w49");
        assert_eq!(
            (current.from, current.to),
            (date(2026, 11, 30), date(2026, 12, 7))
        );

        let last = plan.last().unwrap();
        assert_eq!(last.name, "audit_log_y2026w53");
        assert_eq!((last.from, last.to), (date(2026, 12, 28), date(2027, 1, 4)));

        // Contiguous half-open ranges: no gap and no overlap as the window slides forward.
        for pair in plan.windows(2) {
            assert_eq!(pair[0].to, pair[1].from);
        }
    }

    #[test]
    fn audit_log_names_use_the_iso_week_year_at_a_year_boundary() {
        // 2027-01-01 is a Friday in ISO week 2026-W53: the name must not roll over to 2027-W01.
        let plan = audit_log_partitions(at(2027, 1, 1));
        let current = &plan[AUDIT_WEEKS_BEFORE as usize];
        assert_eq!(current.name, "audit_log_y2026w53");
        assert_eq!(
            (current.from, current.to),
            (date(2026, 12, 28), date(2027, 1, 4))
        );
        // The next week is the first ISO week of 2027.
        assert!(plan.iter().any(|p| p.name == "audit_log_y2027w01"));

        // 2025-12-29 is a Monday in ISO week 2026-W01; the year already moved forward.
        let plan = audit_log_partitions(at(2025, 12, 29));
        let current = &plan[AUDIT_WEEKS_BEFORE as usize];
        assert_eq!(current.name, "audit_log_y2026w01");
        assert_eq!(
            (current.from, current.to),
            (date(2025, 12, 29), date(2026, 1, 5))
        );
    }

    #[test]
    fn metric_snapshot_window_is_yesterday_to_seven_days_ahead() {
        let plan = metric_snapshot_partitions(at(2026, 12, 3));
        assert_eq!(
            plan.len(),
            9,
            "yesterday … +7 days is nine daily partitions"
        );

        let first = &plan[0];
        assert_eq!(first.name, "metric_snapshot_y2026m12d02");
        assert_eq!(
            (first.from, first.to),
            (date(2026, 12, 2), date(2026, 12, 3))
        );

        let current = &plan[METRIC_DAYS_BEFORE as usize];
        assert_eq!(current.name, "metric_snapshot_y2026m12d03");
        assert_eq!(
            (current.from, current.to),
            (date(2026, 12, 3), date(2026, 12, 4))
        );

        let last = plan.last().unwrap();
        assert_eq!(last.name, "metric_snapshot_y2026m12d10");
        assert_eq!(
            (last.from, last.to),
            (date(2026, 12, 10), date(2026, 12, 11))
        );

        for pair in plan.windows(2) {
            assert_eq!(pair[0].to, pair[1].from);
        }

        // Month/year rollover keeps the zero-padded name shape.
        let plan = metric_snapshot_partitions(at(2027, 1, 1));
        assert_eq!(plan[0].name, "metric_snapshot_y2026m12d31");
        assert_eq!(
            plan[METRIC_DAYS_BEFORE as usize].name,
            "metric_snapshot_y2027m01d01"
        );
        assert_eq!(plan.last().unwrap().name, "metric_snapshot_y2027m01d08");
    }

    #[test]
    fn create_sql_matches_the_migration_shape() {
        let audit = &audit_log_partitions(at(2026, 12, 3))[AUDIT_WEEKS_BEFORE as usize];
        assert_eq!(
            audit.create_sql(),
            "create table if not exists audit_log_y2026w49 partition of audit_log \
             for values from ('2026-11-30') to ('2026-12-07')"
        );

        let metric = &metric_snapshot_partitions(at(2026, 12, 3))[METRIC_DAYS_BEFORE as usize];
        assert_eq!(
            metric.create_sql(),
            "create table if not exists metric_snapshot_y2026m12d03 partition of metric_snapshot \
             for values from ('2026-12-03') to ('2026-12-04')"
        );
    }
}

// Database integration tests. `#[sqlx::test]` creates a throwaway database, runs `migrations/` and
// hands the test a pool. They are `#[ignore]`d because the default `cargo test` run has no Postgres;
// run them with:
//
//     $env:DATABASE_URL = "postgres://lattice_app:lattice_dev_pw@127.0.0.1:5432/lattice"
//     cargo test -p lattice-node store::partitions::db_tests -- --ignored --nocapture
#[cfg(test)]
mod db_tests {
    use super::*;
    use crate::store::pg;
    use sqlx::PgPool;

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn maintain_partitions_recreates_a_missing_current_week_and_is_idempotent(pool: PgPool) {
        let audit_plan = audit_log_partitions(Utc::now());
        let current_audit = &audit_plan[AUDIT_WEEKS_BEFORE as usize];
        let metric_plan = metric_snapshot_partitions(Utc::now());
        let current_metric = &metric_plan[METRIC_DAYS_BEFORE as usize];
        assert!(current_audit.name.starts_with("audit_log_y"));
        assert!(current_metric.name.starts_with("metric_snapshot_y"));

        // A round on a freshly migrated database matches the migration's partitions by name/bounds:
        // it creates no duplicates (the metric window is identical; the audit window additionally
        // ensures its +4 week, which the migration's fixed loop does not reach).
        pg::maintain_partitions(&pool)
            .await
            .expect("initial partition maintenance round on a fresh database");
        for (table, expected) in [
            ("audit_log", audit_plan.len() as i64),
            ("metric_snapshot", metric_plan.len() as i64),
        ] {
            let count: i64 = sqlx::query_scalar(
                "select count(*) from pg_inherits i
                 join pg_class p on p.oid = i.inhparent
                 where p.relname = $1",
            )
            .bind(table)
            .fetch_one(&pool)
            .await
            .expect("count partitions");
            assert_eq!(
                count, expected,
                "{table} must not gain duplicate partitions"
            );
        }

        // Simulate a long-running deployment that has left the migration's fixed window: drop the
        // partition that should cover "now" (the migration created it only around the migration date).
        sqlx::query(&format!("drop table if exists {}", current_audit.name))
            .execute(&pool)
            .await
            .expect("drop current audit partition");
        sqlx::query(&format!("drop table if exists {}", current_metric.name))
            .execute(&pool)
            .await
            .expect("drop current metric partition");

        // This is exactly the production failure: audit/metric writes for "now" have no partition.
        let err = sqlx::query("insert into audit_log (action) values ('partition-maint-test')")
            .execute(&pool)
            .await
            .expect_err("audit insert must fail while the current week has no partition");
        assert_eq!(
            err.as_database_error().and_then(|e| e.code()).as_deref(),
            Some("23514"),
            "expected no-partition-of-relation, got: {err}"
        );
        sqlx::query(
            "insert into metric_snapshot (ts, scope, name, value)
             values (now(), 'cluster', 'connections', 1.0)",
        )
        .execute(&pool)
        .await
        .expect_err("metric insert must fail while the current day has no partition");

        // One startup/daily round recreates both missing partitions with the migration's names/bounds.
        pg::maintain_partitions(&pool)
            .await
            .expect("first partition maintenance round");
        sqlx::query("insert into audit_log (action) values ('partition-maint-test')")
            .execute(&pool)
            .await
            .expect("audit insert must succeed after the current week partition is recreated");
        sqlx::query(
            "insert into metric_snapshot (ts, scope, name, value)
             values (now(), 'cluster', 'connections', 1.0)",
        )
        .execute(&pool)
        .await
        .expect("metric insert must succeed after the current day partition is recreated");

        // The new rows land in the plan's partitions (bounds match the migration's shape).
        let audit_partition: String = sqlx::query_scalar(
            "select tableoid::regclass::text from audit_log order by created_at desc limit 1",
        )
        .fetch_one(&pool)
        .await
        .expect("select audit partition");
        assert_eq!(audit_partition, current_audit.name);
        let metric_partition: String =
            sqlx::query_scalar("select tableoid::regclass::text from metric_snapshot limit 1")
                .fetch_one(&pool)
                .await
                .expect("select metric partition");
        assert_eq!(metric_partition, current_metric.name);

        // A second round must be a no-op and must not create duplicate/orphan relations.
        pg::maintain_partitions(&pool)
            .await
            .expect("second partition maintenance round is idempotent");
        for name in [&current_audit.name, &current_metric.name] {
            let count: i64 = sqlx::query_scalar(
                "select count(*) from pg_inherits i
                 join pg_class p on p.oid = i.inhparent
                 join pg_class c on c.oid = i.inhrelid
                 where c.relname = $1",
            )
            .bind(name)
            .fetch_one(&pool)
            .await
            .expect("count partition");
            assert_eq!(count, 1, "partition {name} must exist exactly once");
        }
    }
}
