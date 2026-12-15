## Stage-2 summary (medians of 3 runs per cell)

| Scenario | Mode | Admitted (of 1200) | Success % | Over-admission | Attempts | p50 ms | p95 ms | p99 ms |
|---|---|---|---|---|---|---|---|---|
| Steady (20 clients, 20s) | baseline | 400 sessions | n/a (looping) | 0 | 400 | 1 | 9 | 61 |
| Steady (20 clients, 20s) | hardened | 400 sessions | n/a (looping) | 0 | 400 | 1 | 12 | 19 |
| Herd (1200 at once, no retry) | baseline | 637 | 53.1 | 337 | 1200 | 792 | 954 | 959 |
| Herd (1200 at once, no retry) | hardened | 215 | 17.9 | 0 | 1200 | 214 | 238 | 246 |
| Herd + immediate retry (x5) | baseline | 696 | 58.0 | 396 | 3720 | 178 | 888 | 978 |
| Herd + immediate retry (x5) | hardened | 300 | 25.0 | 0 | 5726 | 67 | 261 | 406 |
| Herd + backoff+jitter (30s deadline) | baseline | 779 | 64.9 | 479 | 11581 | 1 | 773 | 972 |
| Herd + backoff+jitter (30s deadline) | hardened | 300 | 25.0 | 0 | 23878 | 0 | 64 | 268 |

### Failure injection: DB kill — baseline

- scenario herd-retry-backoff, mode baseline: attempts 26122, admitted 801 of 1200, over-admission 501
- type: postgres_stop_start
- pg_stop_at_offset_s: 6.0
- pg_ready_at_offset_s: 17.56
- outage_s: 11.57
- attempts_during_outage_by_status: {'500': 4071, '429': 334}
- first_success_after_pg_ready_ms: None
- service_process_survived: True
- healthz_after_recovery: True
- consistency_check: taken ~3s after pg_isready, while the loadgen was still running and admitted sessions were still held
- session_rows_by_node_at_check: node-a=801
- stats_used_by_node_at_check: node-a=801,node-b=0
- first_non_error_response_after_pg_ready_ms: 7.0
- attempts_after_recovery_by_status: {'429': 18678}
- first_success_note: null is correct here: in both modes the node had already filled (past capacity in baseline) before the stop at 6s, so no slots remained for a post-recovery 201; recovery is evidenced by the immediate return of correct refusal responses

### Failure injection: DB kill — hardened

- scenario herd-retry-backoff, mode hardened: attempts 58032, admitted 300 of 1200, over-admission 0
- type: postgres_stop_start
- pg_stop_at_offset_s: 6.0
- pg_ready_at_offset_s: 17.33
- outage_s: 11.33
- attempts_during_outage_by_status: {'500': 9090, '429': 773}
- first_success_after_pg_ready_ms: None
- service_process_survived: True
- healthz_after_recovery: True
- consistency_check: taken ~3s after pg_isready, while the loadgen was still running and admitted sessions were still held
- session_rows_by_node_at_check: node-a=300
- stats_used_by_node_at_check: node-a=300,node-b=0
- first_non_error_response_after_pg_ready_ms: 2.0
- attempts_after_recovery_by_status: {'429': 42468}
- first_success_note: null is correct here: in both modes the node had already filled (past capacity in baseline) before the stop at 6s, so no slots remained for a post-recovery 201; recovery is evidenced by the immediate return of correct refusal responses

### Failure injection: Node drop — hardened

- scenario herd-failover, mode hardened: attempts 25272, admitted 600 of 1200, over-admission 300
- type: node_capacity_to_zero
- node: node-a
- dropped_at_offset_s: 5.0
- note: clients fail over on sustained refusal (>=6 refusals over >=4s), so failover begins around the drop and becomes total after it
- first_node_b_admission_offset_s: 6.25
- node_b_admissions_before_drop: 0
- node_b_admissions_after_drop: 300
- over_admission_note: the over_admission field (300) is an artifact: it subtracts node-a's FINAL capacity (0, set by this injection) from its admitted delta (300). node-a admitted its 300 while its capacity was still 300; per-node admitted counts (node-a 300 of 300, node-b 300 of 300) are the correct reading - no node exceeded the capacity in force when it admitted.
