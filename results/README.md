# Evidence index

## Final evidence

- `20261218_normal_clockts.txt`, `20261218_stepped_load_clockts.txt`: final latency and reconciliation evidence. `queryable_at` is recorded with `clock_timestamp()` after PostgreSQL writes and before commit.
- `20261218_alert_fire_clear.txt`: final Mailpit fire, suppression, and clear proof.
- `20261218_final_verify.txt`: final combined verification.
- `replay_before.txt`, `replay_after.txt`, `replay_reconcile_after.txt`: 2026-12-15 replay counts before and after replay. The recorded quarantine count rose from 528 to 6,084.

## Drill evidence

Drill logs are kept separately from routine run evidence in [`drills/`](drills/):

- `drills/20261218_drill1_real_kill.txt`: final real container-kill and same-checkpoint recovery proof.
- `drills/20261218_drill2_switchover_proof.txt`: final migration and new-checkpoint switch-over proof.
- `drills/20261218_drill2_bug_repro.txt`: non-passing reproduction retained only to explain the bug discovered before remediation.
- `drills/20261215_*`: earlier Drill 1 and Drill 2 setup, run, and summary evidence.

## Historical evidence

- `20261215_*` outside `drills/`: earlier bind-mount and cold-run evidence. It is retained for timeline context, not for final latency claims.
- `20261217_*`: earlier alert and load-test runs. Latency in these files can capture `queryable_at` before parsing or commit, and the high-rate file explicitly records incomplete combined-run drainage. None supersede the 2026-12-18 isolated evidence.

Superseded files were removed. Evidence uses container-relative paths only; no host usernames or absolute Windows paths are retained.
