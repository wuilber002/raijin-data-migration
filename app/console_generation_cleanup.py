"""Bounded, restartable cleanup of an explicitly retired private namespace.

Only the admitted consolidator owns execution. No prefix-based table discovery,
cascades or original-domain writes are allowed. A cursor and each page of
deletions commit together; capture/history identities are checked every unit.
"""

import json
import hashlib

from sqlalchemy import (Column, DateTime, Integer, MetaData, String, Table, Text,
                        bindparam, case, delete, select, tuple_, update)

from app import console_generation_context as context

metadata = MetaData()
checkpoints = Table('console_generation_cleanup', metadata,
    Column('execution_id', String(32), primary_key=True),
    Column('namespace', String(64), nullable=False),
    Column('purpose', String(16), nullable=False),
    Column('state', String(16), nullable=False),
    Column('table_index', Integer, nullable=False),
    Column('cursor_json', Text, nullable=False),
    Column('table_contract', String(64), nullable=False, default=lambda: TABLE_CONTRACT),
    Column('not_before', DateTime(timezone=True), nullable=False),
    Column('created_at', DateTime(timezone=True), nullable=False),
    Column('updated_at', DateTime(timezone=True), nullable=False))

# Deliberate allowlist, not "all console_* tables". Protected copy receipts,
# transfer history and the root control/job tables are intentionally absent.
# Historical policy snapshots are immutable. Every allowlist extension needs
# a new contract and explicit cursor migration, never a redefined older policy.
NAMESPACE_TABLES_V1 = (
    'console_read_snapshots', 'console_read_contributions', 'console_read_cells',
    'console_read_source_history', 'console_read_bootstrap', 'console_read_routes',
    'console_read_changes', 'console_inventory_members', 'console_inventory_live',
    'console_inventory_generations', 'console_inventory_heads', 'console_inventory_bootstrap',
    'console_read_facts', 'console_read_facts_bootstrap', 'console_read_panel_jobs',
    'console_read_panel_bootstrap', 'console_read_scope_cursors', 'console_read_activation_sources',
    'console_read_activation', 'console_queue_positions', 'console_membership_pending',
    'console_membership_bootstrap', 'console_event_recovery_pending', 'console_event_recovery_jobs',
)
NAMESPACE_TABLES_V2 = NAMESPACE_TABLES_V1
TABLES = NAMESPACE_TABLES_V2
CANONICAL_PROTECTED_V2 = frozenset(('console_read_changes', 'console_read_routes',
    'console_membership_pending', 'console_membership_bootstrap'))
CANONICAL_PROTECTED = CANONICAL_PROTECTED_V2
V1_TABLE_CONTRACT = 'cbe13ad962d248845df1ecf522879f18a117b523a03f90f976eed8a9e31742f4'
TAIL_V2 = ('pins', 'validation-checks', 'validation-summary', 'private-control')
TAIL = TAIL_V2
V2_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version': 2, 'tables': NAMESPACE_TABLES_V2, 'tail': TAIL_V2,
    'protected': sorted(CANONICAL_PROTECTED_V2)}, sort_keys=True).encode()).hexdigest()
TABLE_CONTRACT = V2_TABLE_CONTRACT
NAMESPACE_TABLES_V3 = NAMESPACE_TABLES_V2+('console_cost_cells', 'console_cost_open_clocks',
    'console_cost_generations', 'console_cost_heads')
TABLES = NAMESPACE_TABLES_V3
TAIL_V3 = TAIL_V2
TAIL = TAIL_V3
CANONICAL_PROTECTED_V3 = CANONICAL_PROTECTED_V2
CANONICAL_PROTECTED = CANONICAL_PROTECTED_V3
V3_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version': 3, 'tables': NAMESPACE_TABLES_V3,
    'tail': TAIL_V3, 'protected': sorted(CANONICAL_PROTECTED_V3)}, sort_keys=True).encode()).hexdigest()
TABLE_CONTRACT = V3_TABLE_CONTRACT
NAMESPACE_TABLES_V4 = NAMESPACE_TABLES_V3+('console_cost_broadcasts', 'console_cost_publications')
TAIL_V4 = TAIL_V3
CANONICAL_PROTECTED_V4 = CANONICAL_PROTECTED_V3
V4_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version': 4, 'tables': NAMESPACE_TABLES_V4,
    'tail': TAIL_V4, 'protected': sorted(CANONICAL_PROTECTED_V4)}, sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V4, TAIL_V4, CANONICAL_PROTECTED_V4, V4_TABLE_CONTRACT
NAMESPACE_TABLES_V5 = NAMESPACE_TABLES_V4+('console_cost_parent_parts', 'console_cost_parent_dirty',
    'console_cost_parent_generations', 'console_cost_frame_quantities', 'console_cost_frames', 'console_cost_frame_heads')
TAIL_V5 = TAIL_V4
CANONICAL_PROTECTED_V5 = CANONICAL_PROTECTED_V4
V5_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version': 5, 'tables': NAMESPACE_TABLES_V5,
    'tail': TAIL_V5, 'protected': sorted(CANONICAL_PROTECTED_V5)}, sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V5, TAIL_V5, CANONICAL_PROTECTED_V5, V5_TABLE_CONTRACT
NAMESPACE_TABLES_V6 = NAMESPACE_TABLES_V5+('console_cost_frame_waves',)
TAIL_V6 = TAIL_V5
CANONICAL_PROTECTED_V6 = CANONICAL_PROTECTED_V5
V6_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version': 6, 'tables': NAMESPACE_TABLES_V6,
    'tail': TAIL_V6, 'protected': sorted(CANONICAL_PROTECTED_V6)}, sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V6, TAIL_V6, CANONICAL_PROTECTED_V6, V6_TABLE_CONTRACT
NAMESPACE_TABLES_V7 = NAMESPACE_TABLES_V6+('console_cost_parent_contexts', 'console_cost_parent_documents',
    'console_cost_parent_jobs', 'console_cost_parent_sources', 'console_cost_parent_retired', 'console_cost_parent_control')
TAIL_V7 = TAIL_V6
CANONICAL_PROTECTED_V7 = CANONICAL_PROTECTED_V6
V7_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version': 7, 'tables': NAMESPACE_TABLES_V7,
    'tail': TAIL_V7, 'protected': sorted(CANONICAL_PROTECTED_V7)}, sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V7, TAIL_V7, CANONICAL_PROTECTED_V7, V7_TABLE_CONTRACT
NAMESPACE_TABLES_V8 = NAMESPACE_TABLES_V7+('console_cost_parent_reference_cells', 'console_cost_parent_references')
TAIL_V8 = TAIL_V7
CANONICAL_PROTECTED_V8 = CANONICAL_PROTECTED_V7
V8_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version': 8, 'tables': NAMESPACE_TABLES_V8,
    'tail': TAIL_V8, 'protected': sorted(CANONICAL_PROTECTED_V8)}, sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V8, TAIL_V8, CANONICAL_PROTECTED_V8, V8_TABLE_CONTRACT
NAMESPACE_TABLES_V9 = NAMESPACE_TABLES_V8+('console_report_vector_cells', 'console_report_vector_generations', 'console_report_vector_heads')
TAIL_V9 = TAIL_V8
CANONICAL_PROTECTED_V9 = CANONICAL_PROTECTED_V8
V9_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version': 9, 'tables': NAMESPACE_TABLES_V9,
    'tail': TAIL_V9, 'protected': sorted(CANONICAL_PROTECTED_V9)}, sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V9, TAIL_V9, CANONICAL_PROTECTED_V9, V9_TABLE_CONTRACT
NAMESPACE_TABLES_V10 = NAMESPACE_TABLES_V9+('console_batch_result_references',
    'console_batch_owner_jobs', 'console_batch_owner_bootstrap', 'console_batch_reason_groups')
TAIL_V10 = TAIL_V9
CANONICAL_PROTECTED_V10 = CANONICAL_PROTECTED_V9
V10_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version': 10, 'tables': NAMESPACE_TABLES_V10,
    'tail': TAIL_V10, 'protected': sorted(CANONICAL_PROTECTED_V10)}, sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V10, TAIL_V10, CANONICAL_PROTECTED_V10, V10_TABLE_CONTRACT
NAMESPACE_TABLES_V11 = NAMESPACE_TABLES_V10+('console_batch_validation_dirty', 'console_batch_validation_control')
TAIL_V11 = TAIL_V10
CANONICAL_PROTECTED_V11 = CANONICAL_PROTECTED_V10
V11_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version': 11, 'tables': NAMESPACE_TABLES_V11,
    'tail': TAIL_V11, 'protected': sorted(CANONICAL_PROTECTED_V11)}, sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V11, TAIL_V11, CANONICAL_PROTECTED_V11, V11_TABLE_CONTRACT
NAMESPACE_TABLES_V12 = NAMESPACE_TABLES_V11+('console_batch_page_epochs',)
TAIL_V12 = TAIL_V11
CANONICAL_PROTECTED_V12 = CANONICAL_PROTECTED_V11
V12_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version': 12, 'tables': NAMESPACE_TABLES_V12,
    'tail': TAIL_V12, 'protected': sorted(CANONICAL_PROTECTED_V12)}, sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V12, TAIL_V12, CANONICAL_PROTECTED_V12, V12_TABLE_CONTRACT
NAMESPACE_TABLES_V13 = NAMESPACE_TABLES_V12+('console_report_records',)
TAIL_V13 = TAIL_V12
CANONICAL_PROTECTED_V13 = CANONICAL_PROTECTED_V12
V13_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version': 13, 'tables': NAMESPACE_TABLES_V13,
    'tail': TAIL_V13, 'protected': sorted(CANONICAL_PROTECTED_V13)}, sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V13, TAIL_V13, CANONICAL_PROTECTED_V13, V13_TABLE_CONTRACT
NAMESPACE_TABLES_V14 = NAMESPACE_TABLES_V13+('console_report_history_epochs',)
TAIL_V14 = TAIL_V13
CANONICAL_PROTECTED_V14 = CANONICAL_PROTECTED_V13
V14_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version': 14, 'tables': NAMESPACE_TABLES_V14,
    'tail': TAIL_V14, 'protected': sorted(CANONICAL_PROTECTED_V14)}, sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V14, TAIL_V14, CANONICAL_PROTECTED_V14, V14_TABLE_CONTRACT
NAMESPACE_TABLES_V15 = NAMESPACE_TABLES_V14+('console_report_vector_members',)
TAIL_V15 = TAIL_V14
CANONICAL_PROTECTED_V15 = CANONICAL_PROTECTED_V14
V15_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version': 15, 'tables': NAMESPACE_TABLES_V15,
    'tail': TAIL_V15, 'protected': sorted(CANONICAL_PROTECTED_V15)}, sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V15, TAIL_V15, CANONICAL_PROTECTED_V15, V15_TABLE_CONTRACT
NAMESPACE_TABLES_V16 = NAMESPACE_TABLES_V15+('console_batch_diagnostic_entries',
    'console_batch_diagnostic_bootstrap', 'console_batch_diagnostic_jobs')
TAIL_V16 = TAIL_V15
CANONICAL_PROTECTED_V16 = CANONICAL_PROTECTED_V15
V16_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version': 16, 'tables': NAMESPACE_TABLES_V16,
    'tail': TAIL_V16, 'protected': sorted(CANONICAL_PROTECTED_V16)}, sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V16, TAIL_V16, CANONICAL_PROTECTED_V16, V16_TABLE_CONTRACT
NAMESPACE_TABLES_V17 = NAMESPACE_TABLES_V16+('console_archive_nodes','console_archive_heads','console_archive_jobs',
    'console_archive_bootstrap','console_archive_retired')
TAIL_V17 = TAIL_V16
CANONICAL_PROTECTED_V17 = CANONICAL_PROTECTED_V16
V17_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version':17,'tables':NAMESPACE_TABLES_V17,
    'tail':TAIL_V17,'protected':sorted(CANONICAL_PROTECTED_V17)},sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V17, TAIL_V17, CANONICAL_PROTECTED_V17, V17_TABLE_CONTRACT
NAMESPACE_TABLES_V18 = NAMESPACE_TABLES_V17+('console_failure_groups', 'console_failure_group_heads',
    'console_failure_group_jobs', 'console_failure_group_bootstrap', 'console_failure_group_retired')
TAIL_V18 = TAIL_V17
CANONICAL_PROTECTED_V18 = CANONICAL_PROTECTED_V17
V18_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version':18, 'tables':NAMESPACE_TABLES_V18,
    'tail':TAIL_V18, 'protected':sorted(CANONICAL_PROTECTED_V18)}, sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V18, TAIL_V18, CANONICAL_PROTECTED_V18, V18_TABLE_CONTRACT
NAMESPACE_TABLES_V19 = NAMESPACE_TABLES_V18+('console_wave_report_frames', 'console_wave_report_frame_heads',
    'console_wave_report_frame_control')
TAIL_V19 = TAIL_V18
CANONICAL_PROTECTED_V19 = CANONICAL_PROTECTED_V18
V19_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version':19, 'tables':NAMESPACE_TABLES_V19,
    'tail':TAIL_V19, 'protected':sorted(CANONICAL_PROTECTED_V19)}, sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V19, TAIL_V19, CANONICAL_PROTECTED_V19, V19_TABLE_CONTRACT
NAMESPACE_TABLES_V20 = NAMESPACE_TABLES_V19+('console_completion_geometry', 'console_completion_replays')
TAIL_V20, CANONICAL_PROTECTED_V20 = TAIL_V19, CANONICAL_PROTECTED_V19
V20_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version':20, 'tables':NAMESPACE_TABLES_V20,
    'tail':TAIL_V20, 'protected':sorted(CANONICAL_PROTECTED_V20)}, sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V20, TAIL_V20, CANONICAL_PROTECTED_V20, V20_TABLE_CONTRACT
NAMESPACE_TABLES_V21 = NAMESPACE_TABLES_V20+('console_completion_frame_heads', 'console_completion_frames', 'console_completion_frame_rows')
TAIL_V21, CANONICAL_PROTECTED_V21 = TAIL_V20, CANONICAL_PROTECTED_V20
V21_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version':21, 'tables':NAMESPACE_TABLES_V21,
    'tail':TAIL_V21, 'protected':sorted(CANONICAL_PROTECTED_V21)}, sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V21, TAIL_V21, CANONICAL_PROTECTED_V21, V21_TABLE_CONTRACT
NAMESPACE_TABLES_V22 = NAMESPACE_TABLES_V21+('console_completion_context_heads', 'console_completion_context_jobs',
    'console_completion_context_rows', 'console_completion_membership', 'console_completion_membership_replays')
TAIL_V22, CANONICAL_PROTECTED_V22 = TAIL_V21, CANONICAL_PROTECTED_V21
V22_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version':22, 'tables':NAMESPACE_TABLES_V22,
    'tail':TAIL_V22, 'protected':sorted(CANONICAL_PROTECTED_V22)}, sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V22, TAIL_V22, CANONICAL_PROTECTED_V22, V22_TABLE_CONTRACT
NAMESPACE_TABLES_V23 = NAMESPACE_TABLES_V22+('console_source_completion_builds',
    'console_source_completion_waves', 'console_source_completion_ranges')
TAIL_V23, CANONICAL_PROTECTED_V23 = TAIL_V22, CANONICAL_PROTECTED_V22
V23_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version':23, 'tables':NAMESPACE_TABLES_V23,
    'tail':TAIL_V23, 'protected':sorted(CANONICAL_PROTECTED_V23)}, sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V23, TAIL_V23, CANONICAL_PROTECTED_V23, V23_TABLE_CONTRACT
NAMESPACE_TABLES_V24 = NAMESPACE_TABLES_V23+('console_completion_queue_links',
    'console_completion_queue_replays', 'console_source_completion_queues')
TAIL_V24, CANONICAL_PROTECTED_V24 = TAIL_V23, CANONICAL_PROTECTED_V23
V24_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version':24, 'tables':NAMESPACE_TABLES_V24,
    'tail':TAIL_V24, 'protected':sorted(CANONICAL_PROTECTED_V24)}, sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V24, TAIL_V24, CANONICAL_PROTECTED_V24, V24_TABLE_CONTRACT
NAMESPACE_TABLES_V25 = NAMESPACE_TABLES_V24+('console_source_series_jobs', 'console_source_series_intervals',
    'console_source_series_measurements', 'console_source_series_bins', 'console_source_series_events')
TAIL_V25, CANONICAL_PROTECTED_V25 = TAIL_V24, CANONICAL_PROTECTED_V24
V25_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version':25, 'tables':NAMESPACE_TABLES_V25,
    'tail':TAIL_V25, 'protected':sorted(CANONICAL_PROTECTED_V25)}, sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V25, TAIL_V25, CANONICAL_PROTECTED_V25, V25_TABLE_CONTRACT
NAMESPACE_TABLES_V26 = NAMESPACE_TABLES_V25+('console_source_completion_curve_jobs', 'console_source_completion_curve_points')
TAIL_V26, CANONICAL_PROTECTED_V26 = TAIL_V25, CANONICAL_PROTECTED_V25
V26_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version':26, 'tables':NAMESPACE_TABLES_V26,
    'tail':TAIL_V26, 'protected':sorted(CANONICAL_PROTECTED_V26)}, sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V26, TAIL_V26, CANONICAL_PROTECTED_V26, V26_TABLE_CONTRACT
NAMESPACE_TABLES_V27 = NAMESPACE_TABLES_V26+('console_completion_event_index', 'console_completion_event_counts',
    'console_completion_event_replays')
TAIL_V27, CANONICAL_PROTECTED_V27 = TAIL_V26, CANONICAL_PROTECTED_V26
V27_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version':27,'tables':NAMESPACE_TABLES_V27,
    'tail':TAIL_V27,'protected':sorted(CANONICAL_PROTECTED_V27)},sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V27, TAIL_V27, CANONICAL_PROTECTED_V27, V27_TABLE_CONTRACT
NAMESPACE_TABLES_V28 = NAMESPACE_TABLES_V27+('console_source_completion_documents',)
TAIL_V28, CANONICAL_PROTECTED_V28 = TAIL_V27, CANONICAL_PROTECTED_V27
V28_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version':28,'tables':NAMESPACE_TABLES_V28,
    'tail':TAIL_V28,'protected':sorted(CANONICAL_PROTECTED_V28)},sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V28, TAIL_V28, CANONICAL_PROTECTED_V28, V28_TABLE_CONTRACT
NAMESPACE_TABLES_V29 = NAMESPACE_TABLES_V28+('console_source_completion_jobs','console_source_completion_text_receipts')
TAIL_V29, CANONICAL_PROTECTED_V29 = TAIL_V28, CANONICAL_PROTECTED_V28
V29_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version':29,'tables':NAMESPACE_TABLES_V29,
    'tail':TAIL_V29,'protected':sorted(CANONICAL_PROTECTED_V29)},sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V29, TAIL_V29, CANONICAL_PROTECTED_V29, V29_TABLE_CONTRACT
NAMESPACE_TABLES_V30 = NAMESPACE_TABLES_V29+('console_source_completion_retired',)
TAIL_V30, CANONICAL_PROTECTED_V30 = TAIL_V29, CANONICAL_PROTECTED_V29
V30_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version':30,'tables':NAMESPACE_TABLES_V30,
    'tail':TAIL_V30,'protected':sorted(CANONICAL_PROTECTED_V30)},sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V30, TAIL_V30, CANONICAL_PROTECTED_V30, V30_TABLE_CONTRACT
NAMESPACE_TABLES_V31 = NAMESPACE_TABLES_V30+('console_source_completion_watches',
    'console_source_completion_dependencies','console_source_completion_broadcasts')
TAIL_V31, CANONICAL_PROTECTED_V31 = TAIL_V30, CANONICAL_PROTECTED_V30
V31_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version':31,'tables':NAMESPACE_TABLES_V31,
    'tail':TAIL_V31,'protected':sorted(CANONICAL_PROTECTED_V31)},sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V31, TAIL_V31, CANONICAL_PROTECTED_V31, V31_TABLE_CONTRACT
NAMESPACE_TABLES_V32 = NAMESPACE_TABLES_V31+('console_source_completion_reference_rows',
    'console_source_completion_reference_metadata','console_source_completion_references')
TAIL_V32, CANONICAL_PROTECTED_V32 = TAIL_V31, CANONICAL_PROTECTED_V31
V32_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version':32,'tables':NAMESPACE_TABLES_V32,
    'tail':TAIL_V32,'protected':sorted(CANONICAL_PROTECTED_V32)},sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V32, TAIL_V32, CANONICAL_PROTECTED_V32, V32_TABLE_CONTRACT
NAMESPACE_TABLES_V33 = NAMESPACE_TABLES_V32
TAIL_V33 = TAIL_V32[:-1]+('raw-closure-members','raw-closure-jobs')+TAIL_V32[-1:]
CANONICAL_PROTECTED_V33 = CANONICAL_PROTECTED_V32
V33_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version':33,'tables':NAMESPACE_TABLES_V33,
    'tail':TAIL_V33,'protected':sorted(CANONICAL_PROTECTED_V33)},sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V33, TAIL_V33, CANONICAL_PROTECTED_V33, V33_TABLE_CONTRACT
NAMESPACE_TABLES_V34 = NAMESPACE_TABLES_V33+('console_completion_link_manifests',)
TAIL_V34, CANONICAL_PROTECTED_V34 = TAIL_V33, CANONICAL_PROTECTED_V33
V34_TABLE_CONTRACT = hashlib.sha256(json.dumps({'version':34,'tables':NAMESPACE_TABLES_V34,
    'tail':TAIL_V34,'protected':sorted(CANONICAL_PROTECTED_V34)},sort_keys=True).encode()).hexdigest()
TABLES, TAIL, CANONICAL_PROTECTED, TABLE_CONTRACT = NAMESPACE_TABLES_V34, TAIL_V34, CANONICAL_PROTECTED_V34, V34_TABLE_CONTRACT
NAMESPACE_TABLES_V35=NAMESPACE_TABLES_V34+('console_source_completion_replays',)
TAIL_V35,CANONICAL_PROTECTED_V35=TAIL_V34,CANONICAL_PROTECTED_V34
V35_TABLE_CONTRACT=hashlib.sha256(json.dumps({'version':35,'tables':NAMESPACE_TABLES_V35,
    'tail':TAIL_V35,'protected':sorted(CANONICAL_PROTECTED_V35)},sort_keys=True).encode()).hexdigest()
TABLES,TAIL,CANONICAL_PROTECTED,TABLE_CONTRACT=NAMESPACE_TABLES_V35,TAIL_V35,CANONICAL_PROTECTED_V35,V35_TABLE_CONTRACT
NAMESPACE_TABLES_V36=NAMESPACE_TABLES_V35+('console_source_generation_pairs','console_source_generation_policy')
TAIL_V36,CANONICAL_PROTECTED_V36=TAIL_V35,CANONICAL_PROTECTED_V35
V36_TABLE_CONTRACT=hashlib.sha256(json.dumps({'version':36,'tables':NAMESPACE_TABLES_V36,
    'tail':TAIL_V36,'protected':sorted(CANONICAL_PROTECTED_V36)},sort_keys=True).encode()).hexdigest()
TABLES,TAIL,CANONICAL_PROTECTED,TABLE_CONTRACT=NAMESPACE_TABLES_V36,TAIL_V36,CANONICAL_PROTECTED_V36,V36_TABLE_CONTRACT
NAMESPACE_TABLES_V37=NAMESPACE_TABLES_V36+('console_source_series_input_rows','console_source_series_input_jobs','console_source_series_input_heads')
TAIL_V37,CANONICAL_PROTECTED_V37=TAIL_V36,CANONICAL_PROTECTED_V36
V37_TABLE_CONTRACT=hashlib.sha256(json.dumps({'version':37,'tables':NAMESPACE_TABLES_V37,
    'tail':TAIL_V37,'protected':sorted(CANONICAL_PROTECTED_V37)},sort_keys=True).encode()).hexdigest()
TABLES,TAIL,CANONICAL_PROTECTED,TABLE_CONTRACT=NAMESPACE_TABLES_V37,TAIL_V37,CANONICAL_PROTECTED_V37,V37_TABLE_CONTRACT
NAMESPACE_TABLES_V38=NAMESPACE_TABLES_V37+('console_source_series_parents','console_source_series_subscriptions',
    'console_source_series_broadcasts','console_source_series_service','console_source_series_retired')
TAIL_V38,CANONICAL_PROTECTED_V38=TAIL_V37,CANONICAL_PROTECTED_V37
V38_TABLE_CONTRACT=hashlib.sha256(json.dumps({'version':38,'tables':NAMESPACE_TABLES_V38,
    'tail':TAIL_V38,'protected':sorted(CANONICAL_PROTECTED_V38)},sort_keys=True).encode()).hexdigest()
TABLES,TAIL,CANONICAL_PROTECTED,TABLE_CONTRACT=NAMESPACE_TABLES_V38,TAIL_V38,CANONICAL_PROTECTED_V38,V38_TABLE_CONTRACT
NAMESPACE_TABLES_V39=NAMESPACE_TABLES_V38+('console_source_series_input_seals','console_source_series_input_replays')
TAIL_V39,CANONICAL_PROTECTED_V39=TAIL_V38,CANONICAL_PROTECTED_V38
V39_TABLE_CONTRACT=hashlib.sha256(json.dumps({'version':39,'tables':NAMESPACE_TABLES_V39,
    'tail':TAIL_V39,'protected':sorted(CANONICAL_PROTECTED_V39)},sort_keys=True).encode()).hexdigest()
TABLES,TAIL,CANONICAL_PROTECTED,TABLE_CONTRACT=NAMESPACE_TABLES_V39,TAIL_V39,CANONICAL_PROTECTED_V39,V39_TABLE_CONTRACT
NAMESPACE_TABLES_V40=NAMESPACE_TABLES_V39+('console_source_series_generation_references',
    'console_source_series_generation_points','console_source_series_generation_pairs')
TAIL_V40,CANONICAL_PROTECTED_V40=TAIL_V39,CANONICAL_PROTECTED_V39
V40_TABLE_CONTRACT=hashlib.sha256(json.dumps({'version':40,'tables':NAMESPACE_TABLES_V40,
    'tail':TAIL_V40,'protected':sorted(CANONICAL_PROTECTED_V40)},sort_keys=True).encode()).hexdigest()
TABLES,TAIL,CANONICAL_PROTECTED,TABLE_CONTRACT=NAMESPACE_TABLES_V40,TAIL_V40,CANONICAL_PROTECTED_V40,V40_TABLE_CONTRACT
NAMESPACE_TABLES_V41=NAMESPACE_TABLES_V40+('console_source_series_validation_heads','console_source_series_validation_attempts')
TAIL_V41,CANONICAL_PROTECTED_V41=TAIL_V40,CANONICAL_PROTECTED_V40
V41_TABLE_CONTRACT=hashlib.sha256(json.dumps({'version':41,'tables':NAMESPACE_TABLES_V41,
    'tail':TAIL_V41,'protected':sorted(CANONICAL_PROTECTED_V41)},sort_keys=True).encode()).hexdigest()
TABLES,TAIL,CANONICAL_PROTECTED,TABLE_CONTRACT=NAMESPACE_TABLES_V41,TAIL_V41,CANONICAL_PROTECTED_V41,V41_TABLE_CONTRACT
NAMESPACE_TABLES_V42=NAMESPACE_TABLES_V41+('console_source_series_references',)
TAIL_V42,CANONICAL_PROTECTED_V42=TAIL_V41,CANONICAL_PROTECTED_V41
V42_TABLE_CONTRACT=hashlib.sha256(json.dumps({'version':42,'tables':NAMESPACE_TABLES_V42,
    'tail':TAIL_V42,'protected':sorted(CANONICAL_PROTECTED_V42)},sort_keys=True).encode()).hexdigest()
TABLES,TAIL,CANONICAL_PROTECTED,TABLE_CONTRACT=NAMESPACE_TABLES_V42,TAIL_V42,CANONICAL_PROTECTED_V42,V42_TABLE_CONTRACT
NAMESPACE_TABLES_V43=NAMESPACE_TABLES_V42+('console_pipeline_wave_edges',)
TAIL_V43,CANONICAL_PROTECTED_V43=TAIL_V42,CANONICAL_PROTECTED_V42
V43_TABLE_CONTRACT=hashlib.sha256(json.dumps({'version':43,'tables':NAMESPACE_TABLES_V43,
    'tail':TAIL_V43,'protected':sorted(CANONICAL_PROTECTED_V43)},sort_keys=True).encode()).hexdigest()
TABLES,TAIL,CANONICAL_PROTECTED,TABLE_CONTRACT=NAMESPACE_TABLES_V43,TAIL_V43,CANONICAL_PROTECTED_V43,V43_TABLE_CONTRACT
NAMESPACE_TABLES_V44=NAMESPACE_TABLES_V43+('console_observability_navigation','console_observability_navigation_jobs')
TAIL_V44,CANONICAL_PROTECTED_V44=TAIL_V43,CANONICAL_PROTECTED_V43
V44_TABLE_CONTRACT=hashlib.sha256(json.dumps({'version':44,'tables':NAMESPACE_TABLES_V44,
    'tail':TAIL_V44,'protected':sorted(CANONICAL_PROTECTED_V44)},sort_keys=True).encode()).hexdigest()
TABLES,TAIL,CANONICAL_PROTECTED,TABLE_CONTRACT=NAMESPACE_TABLES_V44,TAIL_V44,CANONICAL_PROTECTED_V44,V44_TABLE_CONTRACT
NAMESPACE_TABLES_V45=NAMESPACE_TABLES_V44+('console_flight_positive_segments',)
TAIL_V45,CANONICAL_PROTECTED_V45=TAIL_V44,CANONICAL_PROTECTED_V44
V45_TABLE_CONTRACT=hashlib.sha256(json.dumps({'version':45,'tables':NAMESPACE_TABLES_V45,
    'tail':TAIL_V45,'protected':sorted(CANONICAL_PROTECTED_V45)},sort_keys=True).encode()).hexdigest()
TABLES,TAIL,CANONICAL_PROTECTED,TABLE_CONTRACT=NAMESPACE_TABLES_V45,TAIL_V45,CANONICAL_PROTECTED_V45,V45_TABLE_CONTRACT
NAMESPACE_TABLES_V46=NAMESPACE_TABLES_V45+('console_flight_lane_inputs','console_flight_lane_windows',
    'console_flight_lane_builds','console_flight_lane_heads')
TAIL_V46,CANONICAL_PROTECTED_V46=TAIL_V45,CANONICAL_PROTECTED_V45
V46_TABLE_CONTRACT=hashlib.sha256(json.dumps({'version':46,'tables':NAMESPACE_TABLES_V46,
    'tail':TAIL_V46,'protected':sorted(CANONICAL_PROTECTED_V46)},sort_keys=True).encode()).hexdigest()
TABLES,TAIL,CANONICAL_PROTECTED,TABLE_CONTRACT=NAMESPACE_TABLES_V46,TAIL_V46,CANONICAL_PROTECTED_V46,V46_TABLE_CONTRACT
NAMESPACE_TABLES_V47=NAMESPACE_TABLES_V46+('console_flight_queue_frames',)
TAIL_V47,CANONICAL_PROTECTED_V47=TAIL_V46,CANONICAL_PROTECTED_V46
V47_TABLE_CONTRACT=hashlib.sha256(json.dumps({'version':47,'tables':NAMESPACE_TABLES_V47,
    'tail':TAIL_V47,'protected':sorted(CANONICAL_PROTECTED_V47)},sort_keys=True).encode()).hexdigest()
TABLES,TAIL,CANONICAL_PROTECTED,TABLE_CONTRACT=NAMESPACE_TABLES_V47,TAIL_V47,CANONICAL_PROTECTED_V47,V47_TABLE_CONTRACT
NAMESPACE_TABLES_V48=NAMESPACE_TABLES_V47+('console_flight_capacity_winners','console_flight_source_capacity')
TAIL_V48,CANONICAL_PROTECTED_V48=TAIL_V47,CANONICAL_PROTECTED_V47
V48_TABLE_CONTRACT=hashlib.sha256(json.dumps({'version':48,'tables':NAMESPACE_TABLES_V48,
    'tail':TAIL_V48,'protected':sorted(CANONICAL_PROTECTED_V48)},sort_keys=True).encode()).hexdigest()
TABLES,TAIL,CANONICAL_PROTECTED,TABLE_CONTRACT=NAMESPACE_TABLES_V48,TAIL_V48,CANONICAL_PROTECTED_V48,V48_TABLE_CONTRACT
NAMESPACE_TABLES_V49=NAMESPACE_TABLES_V48+('console_flight_capacity_observations','console_flight_capacity_owners','console_flight_capacity_replays')
TAIL_V49,CANONICAL_PROTECTED_V49=TAIL_V48,CANONICAL_PROTECTED_V48
V49_TABLE_CONTRACT=hashlib.sha256(json.dumps({'version':49,'tables':NAMESPACE_TABLES_V49,
    'tail':TAIL_V49,'protected':sorted(CANONICAL_PROTECTED_V49)},sort_keys=True).encode()).hexdigest()
TABLES,TAIL,CANONICAL_PROTECTED,TABLE_CONTRACT=NAMESPACE_TABLES_V49,TAIL_V49,CANONICAL_PROTECTED_V49,V49_TABLE_CONTRACT
NAMESPACE_TABLES_V50=NAMESPACE_TABLES_V49+('console_flight_idle_builds',)
TAIL_V50,CANONICAL_PROTECTED_V50=TAIL_V49,CANONICAL_PROTECTED_V49
V50_TABLE_CONTRACT=hashlib.sha256(json.dumps({'version':50,'tables':NAMESPACE_TABLES_V50,
    'tail':TAIL_V50,'protected':sorted(CANONICAL_PROTECTED_V50)},sort_keys=True).encode()).hexdigest()
TABLES,TAIL,CANONICAL_PROTECTED,TABLE_CONTRACT=NAMESPACE_TABLES_V50,TAIL_V50,CANONICAL_PROTECTED_V50,V50_TABLE_CONTRACT
NAMESPACE_TABLES_V51=NAMESPACE_TABLES_V50+('console_flight_capacity_copies','console_flight_capacity_builds')
TAIL_V51,CANONICAL_PROTECTED_V51=TAIL_V50,CANONICAL_PROTECTED_V50
V51_TABLE_CONTRACT=hashlib.sha256(json.dumps({'version':51,'tables':NAMESPACE_TABLES_V51,
    'tail':TAIL_V51,'protected':sorted(CANONICAL_PROTECTED_V51)},sort_keys=True).encode()).hexdigest()
TABLES,TAIL,CANONICAL_PROTECTED,TABLE_CONTRACT=NAMESPACE_TABLES_V51,TAIL_V51,CANONICAL_PROTECTED_V51,V51_TABLE_CONTRACT
NAMESPACE_TABLES_V52=NAMESPACE_TABLES_V51+('console_flight_point_leases','console_flight_points_retired')
TAIL_V52,CANONICAL_PROTECTED_V52=TAIL_V51,CANONICAL_PROTECTED_V51
V52_TABLE_CONTRACT=hashlib.sha256(json.dumps({'version':52,'tables':NAMESPACE_TABLES_V52,
    'tail':TAIL_V52,'protected':sorted(CANONICAL_PROTECTED_V52)},sort_keys=True).encode()).hexdigest()
TABLES,TAIL,CANONICAL_PROTECTED,TABLE_CONTRACT=NAMESPACE_TABLES_V52,TAIL_V52,CANONICAL_PROTECTED_V52,V52_TABLE_CONTRACT
NAMESPACE_TABLES_V53=NAMESPACE_TABLES_V52+('console_flight_live_inputs','console_flight_live_replays')
TAIL_V53,CANONICAL_PROTECTED_V53=TAIL_V52,CANONICAL_PROTECTED_V52
V53_TABLE_CONTRACT=hashlib.sha256(json.dumps({'version':53,'tables':NAMESPACE_TABLES_V53,
    'tail':TAIL_V53,'protected':sorted(CANONICAL_PROTECTED_V53)},sort_keys=True).encode()).hexdigest()
TABLES,TAIL,CANONICAL_PROTECTED,TABLE_CONTRACT=NAMESPACE_TABLES_V53,TAIL_V53,CANONICAL_PROTECTED_V53,V53_TABLE_CONTRACT
NAMESPACE_TABLES_V54=NAMESPACE_TABLES_V53+('console_flight_basis_images','console_flight_capacity_bases')
TAIL_V54,CANONICAL_PROTECTED_V54=TAIL_V53,CANONICAL_PROTECTED_V53
V54_TABLE_CONTRACT=hashlib.sha256(json.dumps({'version':54,'tables':NAMESPACE_TABLES_V54,
    'tail':TAIL_V54,'protected':sorted(CANONICAL_PROTECTED_V54)},sort_keys=True).encode()).hexdigest()
TABLES,TAIL,CANONICAL_PROTECTED,TABLE_CONTRACT=NAMESPACE_TABLES_V54,TAIL_V54,CANONICAL_PROTECTED_V54,V54_TABLE_CONTRACT
NAMESPACE_TABLES_V55=NAMESPACE_TABLES_V54+('console_flight_capacity_hierarchies',)
TAIL_V55,CANONICAL_PROTECTED_V55=TAIL_V54,CANONICAL_PROTECTED_V54
V55_TABLE_CONTRACT=hashlib.sha256(json.dumps({'version':55,'tables':NAMESPACE_TABLES_V55,
    'tail':TAIL_V55,'protected':sorted(CANONICAL_PROTECTED_V55)},sort_keys=True).encode()).hexdigest()
TABLES,TAIL,CANONICAL_PROTECTED,TABLE_CONTRACT=NAMESPACE_TABLES_V55,TAIL_V55,CANONICAL_PROTECTED_V55,V55_TABLE_CONTRACT


def migrate_v1_checkpoints(connection):
    """The original namespace/pin stages are unchanged; old final cursor is empty.

    Historical DONE rows keep their original contract. Unknown/corrupt records
    are not guessed. The new validation stages run before private-slot removal.
    """
    context.require_active()
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V1_TABLE_CONTRACT,
        checkpoints.c.state != 'DONE', checkpoints.c.table_index >= 0,
        (checkpoints.c.table_index < len(NAMESPACE_TABLES_V1)+1) |
        ((checkpoints.c.table_index == len(NAMESPACE_TABLES_V1)+1) & (checkpoints.c.cursor_json == '[]')))
        .values(table_contract=V2_TABLE_CONTRACT))


def migrate_v2_checkpoints(connection):
    """Only known V2 namespace/pin/proof positions map into the V3 allowlist."""
    context.require_active()
    old_count = len(NAMESPACE_TABLES_V2)
    added = len(NAMESPACE_TABLES_V3)-old_count
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V2_TABLE_CONTRACT,
        checkpoints.c.state != 'DONE', checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V2),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V3_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count, checkpoints.c.table_index+added),
                else_=checkpoints.c.table_index)))


def _table(name):
    from app import console_read_models as rm
    from app import console_completion_geometry
    from app import console_completion_frames
    from app import console_completion_contexts
    from app import console_completion_membership
    from app import console_source_completion_builds
    from app import console_completion_queue_links
    from app import console_completion_link_snapshots
    from app import console_source_completion_replay
    from app import console_source_generation
    from app import console_source_series_inputs
    from app import console_source_series_replay
    from app import console_source_series_generation
    from app import console_source_series_validation
    from app import console_source_series_reference
    from app import console_source_series
    from app import console_source_completion_curve
    from app import console_completion_events
    from app import console_source_completion_document
    if name not in TABLES:
        raise ValueError('Unknown projection cleanup table')
    for owner in (rm.metadata, rm.inventory.metadata, rm.facts.metadata, rm.scopes.metadata,
                  rm.queue_index.metadata, rm.membership.metadata, rm.event_recovery.metadata, rm.cost_units.metadata,
                  rm.cost_publications.metadata, rm.cost_parent_builds.metadata, rm.cost_frames.metadata,
                  rm.cost_wave_frames.metadata, rm.cost_parents.metadata, rm.report_vectors.metadata,
                  rm.batch_recovery.metadata, rm.batch_reasons.metadata, rm.batch_validation.metadata,
                  rm.report_page_tokens.metadata, rm.report_records.metadata, rm.report_history_pages.metadata,
                  rm.batch_diagnostics.metadata, rm.archive_index.metadata, rm.failure_groups.metadata, rm.wave_report_frames.metadata,
                  console_completion_geometry.metadata, console_completion_frames.metadata, console_completion_contexts.metadata,
                  console_completion_membership.metadata, console_source_completion_builds.metadata, console_completion_queue_links.metadata,
                  console_source_series.metadata, console_source_completion_curve.metadata, console_completion_events.metadata,
                  console_source_completion_document.metadata,rm.source_completion_driver.metadata,
                  rm.source_completion_driver.retention.metadata,rm.source_completion_driver.watch.metadata,
                  console_completion_link_snapshots.metadata,console_source_completion_replay.metadata,console_source_generation.metadata,
                  console_source_series_inputs.metadata,console_source_series_inputs.certificates.metadata,
                  console_source_series_replay.metadata,console_source_series_generation.metadata,console_source_series_validation.metadata,
                  console_source_series_reference.metadata,
                  rm.source_series_driver.metadata,rm.pipeline_history.metadata,rm.observability_navigation.metadata,
                  rm.flight_lane_inputs.metadata,rm.flight_lane_builds.metadata,rm.flight_queue_frames.metadata,
                  rm.flight_source_capacity.metadata,rm.flight_capacity_inputs.metadata,rm.flight_idle_builds.metadata,
                  rm.flight_capacity_builds.metadata,rm.flight_retention.metadata,rm.flight_live_inputs.metadata,rm.flight_capacity_basis.metadata,
                  rm.flight_capacity_hierarchy.metadata):
        if name in owner.tables:
            return owner.tables[name]
    raise RuntimeError('Missing cleanup table definition')


def migrate_v3_checkpoints(connection):
    """Known V3 namespace cursors retain their position; its tail moves by two."""
    context.require_active()
    old_count = len(NAMESPACE_TABLES_V3)
    added = len(NAMESPACE_TABLES_V4)-old_count
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V3_TABLE_CONTRACT,
        checkpoints.c.state != 'DONE', checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V3),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V4_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count, checkpoints.c.table_index+added),
                else_=checkpoints.c.table_index)))


def migrate_v4_checkpoints(connection):
    """Retain known V4 namespace positions; move its protected tail by six."""
    context.require_active()
    old_count = len(NAMESPACE_TABLES_V4)
    added = len(NAMESPACE_TABLES_V5)-old_count
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V4_TABLE_CONTRACT,
        checkpoints.c.state != 'DONE', checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V4),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V5_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count, checkpoints.c.table_index+added),
                else_=checkpoints.c.table_index)))


def migrate_v5_checkpoints(connection):
    """Known V5 positions retain their cursor; its tail moves by one table."""
    context.require_active()
    old_count = len(NAMESPACE_TABLES_V5)
    added = len(NAMESPACE_TABLES_V6)-old_count
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V5_TABLE_CONTRACT,
        checkpoints.c.state != 'DONE', checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V5),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V6_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count, checkpoints.c.table_index+added),
                else_=checkpoints.c.table_index)))


def migrate_v6_checkpoints(connection):
    """Only known unfinished V6 positions; protected tail moves by six."""
    context.require_active()
    old_count = len(NAMESPACE_TABLES_V6)
    added = len(NAMESPACE_TABLES_V7)-old_count
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V6_TABLE_CONTRACT,
        checkpoints.c.state != 'DONE', checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V6),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V7_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count, checkpoints.c.table_index+added),
                else_=checkpoints.c.table_index)))


def migrate_v7_checkpoints(connection):
    """Known unfinished V7 positions retain their cursor; tail moves by two."""
    context.require_active()
    old_count = len(NAMESPACE_TABLES_V7)
    added = len(NAMESPACE_TABLES_V8)-old_count
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V7_TABLE_CONTRACT,
        checkpoints.c.state != 'DONE', checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V7),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V8_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count, checkpoints.c.table_index+added),
                else_=checkpoints.c.table_index)))


def migrate_v8_checkpoints(connection):
    """Known unfinished V8 positions keep their cursor; tail moves by three."""
    context.require_active()
    old_count = len(NAMESPACE_TABLES_V8)
    added = len(NAMESPACE_TABLES_V9)-old_count
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V8_TABLE_CONTRACT,
        checkpoints.c.state != 'DONE', checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V8),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V9_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count, checkpoints.c.table_index+added),
                else_=checkpoints.c.table_index)))


def migrate_v9_checkpoints(connection):
    """Known unfinished V9 positions keep their PK cursor; tail moves by four.

    V9 remains immutable. Completed and unknown future/corrupt tail positions
    are not reinterpreted. This is metadata only, with no namespace/domain scan.
    """
    context.require_active()
    old_count = len(NAMESPACE_TABLES_V9)
    added = len(NAMESPACE_TABLES_V10)-old_count
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V9_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING', 'WORKING')), checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V9),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V10_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count, checkpoints.c.table_index+added),
                else_=checkpoints.c.table_index)))


def migrate_v10_checkpoints(connection):
    """Append two derived namespace stages without reinterpreting V10 tails."""
    context.require_active()
    old_count = len(NAMESPACE_TABLES_V10)
    added = len(NAMESPACE_TABLES_V11)-old_count
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V10_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING', 'WORKING')), checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V10),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V11_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count, checkpoints.c.table_index+added),
                else_=checkpoints.c.table_index)))


def migrate_v11_checkpoints(connection):
    """Epochs follow source rows: cleanup-trigger invalidations cannot resurrect them."""
    context.require_active()
    old_count = len(NAMESPACE_TABLES_V11)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V11_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING', 'WORKING')), checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V11),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V12_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count, checkpoints.c.table_index+1),
                else_=checkpoints.c.table_index)))


def migrate_v12_checkpoints(connection):
    """Append only the metadata record stage; preserve known namespace cursors."""
    context.require_active()
    old_count = len(NAMESPACE_TABLES_V12)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V12_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING', 'WORKING')), checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V12),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V13_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count, checkpoints.c.table_index+1),
                else_=checkpoints.c.table_index)))


def migrate_v13_checkpoints(connection):
    """Collection tombstones are cleaned after their source records/triggers."""
    context.require_active()
    old_count = len(NAMESPACE_TABLES_V13)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V13_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING', 'WORKING')), checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V13),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V14_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count, checkpoints.c.table_index+1),
                else_=checkpoints.c.table_index)))


def migrate_v14_checkpoints(connection):
    """Append report members without changing known V14 namespace/tail positions."""
    context.require_active()
    old_count = len(NAMESPACE_TABLES_V14)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V14_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING', 'WORKING')), checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V14),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V15_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count, checkpoints.c.table_index+1),
                else_=checkpoints.c.table_index)))


def migrate_v15_checkpoints(connection):
    """Append diagnosis tables AFTER their invalidating sources; queue is last."""
    context.require_active()
    old_count = len(NAMESPACE_TABLES_V15)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V15_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING', 'WORKING')), checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V15),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V16_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count, checkpoints.c.table_index+3),
                else_=checkpoints.c.table_index)))


def migrate_v16_checkpoints(connection):
    """Archive indexes are derived; canonical recovery evidence is not a GC target."""
    context.require_active()
    old_count=len(NAMESPACE_TABLES_V16)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract==V16_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index>=0,
        checkpoints.c.table_index<old_count+len(TAIL_V16),
        (checkpoints.c.table_index<old_count+2)|(checkpoints.c.cursor_json=='[]'))
        .values(table_contract=V17_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index>=old_count,checkpoints.c.table_index+5),else_=checkpoints.c.table_index)))


def migrate_v17_checkpoints(connection):
    """Only known V17 cursors; immutable canonical failure evidence excluded."""
    context.require_active()
    old_count = len(NAMESPACE_TABLES_V17)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V17_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING', 'WORKING')), checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V17),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V18_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count, checkpoints.c.table_index+5),
                else_=checkpoints.c.table_index)))


def migrate_v18_checkpoints(connection):
    """Append only derived current-frame stages; known V18 cursors retain PKs."""
    context.require_active()
    old_count = len(NAMESPACE_TABLES_V18)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V18_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING', 'WORKING')), checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V18),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V19_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count, checkpoints.c.table_index+3),
                else_=checkpoints.c.table_index)))


def migrate_v19_checkpoints(connection):
    """Append source-owned numeric geometry; preserve known V19 PK cursors."""
    context.require_active()
    old_count = len(NAMESPACE_TABLES_V19)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V19_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING', 'WORKING')), checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V19),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V20_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count, checkpoints.c.table_index+2),
                else_=checkpoints.c.table_index)))


def migrate_v20_checkpoints(connection):
    """Append private temporal frames without changing historical PK meaning."""
    context.require_active()
    old_count = len(NAMESPACE_TABLES_V20)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V20_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING', 'WORKING')), checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V20),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V21_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count, checkpoints.c.table_index+3),
                else_=checkpoints.c.table_index)))


def migrate_v21_checkpoints(connection):
    """Append context copies; preserve known namespace cursors and old tails."""
    context.require_active()
    old_count = len(NAMESPACE_TABLES_V21)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V21_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING', 'WORKING')), checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V21),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V22_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count, checkpoints.c.table_index+5),
                else_=checkpoints.c.table_index)))


def migrate_v22_checkpoints(connection):
    """Append private source folds without reinterpreting prior GC contracts."""
    context.require_active()
    old_count = len(NAMESPACE_TABLES_V22)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V22_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING', 'WORKING')), checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V22),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V23_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count, checkpoints.c.table_index+3),
                else_=checkpoints.c.table_index)))


def migrate_v23_checkpoints(connection):
    """Append three private queue tables; known tails shift, unknown data stays."""
    context.require_active()
    old_count = len(NAMESPACE_TABLES_V23)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V23_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING', 'WORKING')), checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V23),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V24_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count, checkpoints.c.table_index+3),
                else_=checkpoints.c.table_index)))


def migrate_v24_checkpoints(connection):
    """Append empty private series tables; preserve unknown and completed GC."""
    context.require_active()
    old_count = len(NAMESPACE_TABLES_V24)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V24_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING', 'WORKING')), checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V24),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V25_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count, checkpoints.c.table_index+5),
                else_=checkpoints.c.table_index)))


def migrate_v25_checkpoints(connection):
    """Only translate known active GC positions; canonical texts stay protected."""
    context.require_active()
    old_count = len(NAMESPACE_TABLES_V25)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V25_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING', 'WORKING')), checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V25),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V26_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count, checkpoints.c.table_index+2),
                else_=checkpoints.c.table_index)))


def migrate_v26_checkpoints(connection):
    """Append three direct-event tables, translating only known active GC26."""
    context.require_active()
    old_count = len(NAMESPACE_TABLES_V26)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V26_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V26),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V27_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count,checkpoints.c.table_index+3),
                else_=checkpoints.c.table_index)))


def migrate_v27_checkpoints(connection):
    """Append the immutable document, translating only known active GC27."""
    context.require_active()
    old_count = len(NAMESPACE_TABLES_V27)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V27_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')), checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V27),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V28_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count,checkpoints.c.table_index+1),
                else_=checkpoints.c.table_index)))


def migrate_v28_checkpoints(connection):
    """Append explicit completion jobs/receipts, translating known active GC28."""
    context.require_active()
    old_count = len(NAMESPACE_TABLES_V28)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V28_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V28),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V29_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count,checkpoints.c.table_index+2),
                else_=checkpoints.c.table_index)))


def migrate_v29_checkpoints(connection):
    """Append private point retirement; only known active namespace cursors move."""
    context.require_active()
    old_count = len(NAMESPACE_TABLES_V29)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V29_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V29),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V30_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count,checkpoints.c.table_index+1),
                else_=checkpoints.c.table_index)))


def migrate_v30_checkpoints(connection):
    """Append explicit watches/dependencies without rewriting historical contracts."""
    context.require_active()
    old_count=len(NAMESPACE_TABLES_V30)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V30_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V30),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V31_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count,checkpoints.c.table_index+3),
                else_=checkpoints.c.table_index)))


def migrate_v31_checkpoints(connection):
    """Append private reference journals; preserve unknown/historical policies."""
    context.require_active()
    old_count=len(NAMESPACE_TABLES_V31)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract == V31_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index >= 0,
        checkpoints.c.table_index < old_count+len(TAIL_V31),
        (checkpoints.c.table_index < old_count+2) | (checkpoints.c.cursor_json == '[]'))
        .values(table_contract=V32_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index >= old_count,checkpoints.c.table_index+3),
                else_=checkpoints.c.table_index)))


def migrate_v32_checkpoints(connection):
    """Known unfinished GC32 inserts proof retirement before private-control.

    Earlier stages keep their exact index/cursor. The former final stage has
    no cursor and now enters the new two-stage tail; historical DONE stays put.
    """
    context.require_active()
    count=len(NAMESPACE_TABLES_V32)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract==V32_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index>=0,
        checkpoints.c.table_index<count+len(TAIL_V32),
        (checkpoints.c.table_index<count+2) | (checkpoints.c.cursor_json=='[]'))
        .values(table_contract=V33_TABLE_CONTRACT))


def migrate_v33_checkpoints(connection):
    """Append sealed-input metadata; preserve typed cursors in the raw tail."""
    context.require_active()
    count=len(NAMESPACE_TABLES_V33)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract==V33_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index>=0,
        checkpoints.c.table_index<count+len(TAIL_V33),
        (checkpoints.c.table_index<count+2)
        | checkpoints.c.table_index.in_((count+3,count+4))
        | (checkpoints.c.cursor_json=='[]'))
        .values(table_contract=V34_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index>=count,checkpoints.c.table_index+1),
                else_=checkpoints.c.table_index)))


def migrate_v34_checkpoints(connection):
    """Append replay receipts without changing any existing raw-tail cursor."""
    context.require_active()
    count=len(NAMESPACE_TABLES_V34)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract==V34_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index>=0,
        checkpoints.c.table_index<count+len(TAIL_V34),
        (checkpoints.c.table_index<count+2)|checkpoints.c.table_index.in_((count+3,count+4))|(checkpoints.c.cursor_json=='[]'))
        .values(table_contract=V35_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index>=count,checkpoints.c.table_index+1),else_=checkpoints.c.table_index)))


def migrate_v35_checkpoints(connection):
    """Append source comparisons; all existing raw-tail positions retain meaning."""
    context.require_active();count=len(NAMESPACE_TABLES_V35)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract==V35_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index>=0,
        checkpoints.c.table_index<count+len(TAIL_V35),
        (checkpoints.c.table_index<count+2)|checkpoints.c.table_index.in_((count+3,count+4))|(checkpoints.c.cursor_json=='[]'))
        .values(table_contract=V36_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index>=count,checkpoints.c.table_index+2),else_=checkpoints.c.table_index)))


def migrate_v36_checkpoints(connection):
    """Append throughput capture tables without reinterpreting raw-tail cursors."""
    context.require_active();count=len(NAMESPACE_TABLES_V36)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract==V36_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index>=0,
        checkpoints.c.table_index<count+len(TAIL_V36),
        (checkpoints.c.table_index<count+2)|checkpoints.c.table_index.in_((count+3,count+4))|(checkpoints.c.cursor_json=='[]'))
        .values(table_contract=V37_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index>=count,checkpoints.c.table_index+3),else_=checkpoints.c.table_index)))


def migrate_v37_checkpoints(connection):
    """Append private throughput drivers while retaining all paid cursor meanings."""
    context.require_active();count=len(NAMESPACE_TABLES_V37)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract==V37_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index>=0,
        checkpoints.c.table_index<count+len(TAIL_V37),
        (checkpoints.c.table_index<count+2)|checkpoints.c.table_index.in_((count+3,count+4))|(checkpoints.c.cursor_json=='[]'))
        .values(table_contract=V38_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index>=count,checkpoints.c.table_index+5),else_=checkpoints.c.table_index)))


def migrate_v38_checkpoints(connection):
    """Append throughput seals without changing existing raw-tail cursor shapes."""
    context.require_active();count=len(NAMESPACE_TABLES_V38)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract==V38_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index>=0,
        checkpoints.c.table_index<count+len(TAIL_V38),
        (checkpoints.c.table_index<count+2)|checkpoints.c.table_index.in_((count+3,count+4))|(checkpoints.c.cursor_json=='[]'))
        .values(table_contract=V39_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index>=count,checkpoints.c.table_index+2),else_=checkpoints.c.table_index)))


def migrate_v39_checkpoints(connection):
    """Append private matrix-pair rows, retaining every known tail cursor."""
    context.require_active();count=len(NAMESPACE_TABLES_V39)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract==V39_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index>=0,
        checkpoints.c.table_index<count+len(TAIL_V39),
        (checkpoints.c.table_index<count+2)|checkpoints.c.table_index.in_((count+3,count+4))|(checkpoints.c.cursor_json=='[]'))
        .values(table_contract=V40_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index>=count,checkpoints.c.table_index+3),else_=checkpoints.c.table_index)))


def migrate_v40_checkpoints(connection):
    """Add scoped throughput proof metadata without changing typed tail keys."""
    context.require_active();count=len(NAMESPACE_TABLES_V40)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract==V40_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index>=0,
        checkpoints.c.table_index<count+len(TAIL_V40),
        (checkpoints.c.table_index<count+2)|checkpoints.c.table_index.in_((count+3,count+4))|(checkpoints.c.cursor_json=='[]'))
        .values(table_contract=V41_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index>=count,checkpoints.c.table_index+2),else_=checkpoints.c.table_index)))


def migrate_v41_checkpoints(connection):
    """Insert the original-series request before the existing typed tail."""
    context.require_active();count=len(NAMESPACE_TABLES_V41)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract==V41_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index>=0,
        checkpoints.c.table_index<count+len(TAIL_V41),
        (checkpoints.c.table_index<count+2)|checkpoints.c.table_index.in_((count+3,count+4))|(checkpoints.c.cursor_json=='[]'))
        .values(table_contract=V42_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index>=count,checkpoints.c.table_index+1),else_=checkpoints.c.table_index)))


def migrate_v42_checkpoints(connection):
    """Add pipeline edges, preserving known typed tails and DONE receipts."""
    context.require_active();count=len(NAMESPACE_TABLES_V42)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract==V42_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index>=0,
        checkpoints.c.table_index<count+len(TAIL_V42),
        (checkpoints.c.table_index<count+2)|checkpoints.c.table_index.in_((count+3,count+4))|(checkpoints.c.cursor_json=='[]'))
        .values(table_contract=V43_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index>=count,checkpoints.c.table_index+1),else_=checkpoints.c.table_index)))


def migrate_v43_checkpoints(connection):
    """Add sparse evidence tables; never guess unknown or completed cursors."""
    context.require_active();count=len(NAMESPACE_TABLES_V43)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract==V43_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index>=0,
        checkpoints.c.table_index<count+len(TAIL_V43),
        (checkpoints.c.table_index<count+2)|checkpoints.c.table_index.in_((count+3,count+4))|(checkpoints.c.cursor_json=='[]'))
        .values(table_contract=V44_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index>=count,checkpoints.c.table_index+2),else_=checkpoints.c.table_index)))


def migrate_v44_checkpoints(connection):
    """Add sparse lane selection; preserve unknown/DONE cursors and typed tails."""
    context.require_active();count=len(NAMESPACE_TABLES_V44)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract==V44_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index>=0,
        checkpoints.c.table_index<count+len(TAIL_V44),
        (checkpoints.c.table_index<count+2)|checkpoints.c.table_index.in_((count+3,count+4))|(checkpoints.c.cursor_json=='[]'))
        .values(table_contract=V45_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index>=count,checkpoints.c.table_index+1),else_=checkpoints.c.table_index)))


def migrate_v45_checkpoints(connection):
    """Append bounded lane artifacts; never reinterpret unknown/DONE cursors."""
    context.require_active();count=len(NAMESPACE_TABLES_V45)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract==V45_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index>=0,
        checkpoints.c.table_index<count+len(TAIL_V45),
        (checkpoints.c.table_index<count+2)|checkpoints.c.table_index.in_((count+3,count+4))|(checkpoints.c.cursor_json=='[]'))
        .values(table_contract=V46_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index>=count,checkpoints.c.table_index+4),else_=checkpoints.c.table_index)))


def migrate_v46_checkpoints(connection):
    context.require_active();count=len(NAMESPACE_TABLES_V46)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract==V46_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index>=0,
        checkpoints.c.table_index<count+len(TAIL_V46),
        (checkpoints.c.table_index<count+2)|checkpoints.c.table_index.in_((count+3,count+4))|(checkpoints.c.cursor_json=='[]'))
        .values(table_contract=V47_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index>=count,checkpoints.c.table_index+1),else_=checkpoints.c.table_index)))


def migrate_v47_checkpoints(connection):
    context.require_active();count=len(NAMESPACE_TABLES_V47)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract==V47_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index>=0,
        checkpoints.c.table_index<count+len(TAIL_V47),
        (checkpoints.c.table_index<count+2)|checkpoints.c.table_index.in_((count+3,count+4))|(checkpoints.c.cursor_json=='[]'))
        .values(table_contract=V48_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index>=count,checkpoints.c.table_index+2),else_=checkpoints.c.table_index)))


def migrate_v48_checkpoints(connection):
    context.require_active();count=len(NAMESPACE_TABLES_V48)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract==V48_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index>=0,
        checkpoints.c.table_index<count+len(TAIL_V48),
        (checkpoints.c.table_index<count+2)|checkpoints.c.table_index.in_((count+3,count+4))|(checkpoints.c.cursor_json=='[]'))
        .values(table_contract=V49_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index>=count,checkpoints.c.table_index+3),else_=checkpoints.c.table_index)))


def migrate_v49_checkpoints(connection):
    context.require_active();count=len(NAMESPACE_TABLES_V49)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract==V49_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index>=0,
        checkpoints.c.table_index<count+len(TAIL_V49),
        (checkpoints.c.table_index<count+2)|checkpoints.c.table_index.in_((count+3,count+4))|(checkpoints.c.cursor_json=='[]'))
        .values(table_contract=V50_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index>=count,checkpoints.c.table_index+1),else_=checkpoints.c.table_index)))


def migrate_v50_checkpoints(connection):
    context.require_active();count=len(NAMESPACE_TABLES_V50)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract==V50_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index>=0,
        checkpoints.c.table_index<count+len(TAIL_V50),
        (checkpoints.c.table_index<count+2)|checkpoints.c.table_index.in_((count+3,count+4))|(checkpoints.c.cursor_json=='[]'))
        .values(table_contract=V51_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index>=count,checkpoints.c.table_index+2),else_=checkpoints.c.table_index)))


def migrate_v51_checkpoints(connection):
    context.require_active();count=len(NAMESPACE_TABLES_V51)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract==V51_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index>=0,
        checkpoints.c.table_index<count+len(TAIL_V51),
        (checkpoints.c.table_index<count+2)|checkpoints.c.table_index.in_((count+3,count+4))|(checkpoints.c.cursor_json=='[]'))
        .values(table_contract=V52_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index>=count,checkpoints.c.table_index+2),else_=checkpoints.c.table_index)))


def migrate_v52_checkpoints(connection):
    context.require_active();count=len(NAMESPACE_TABLES_V52)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract==V52_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index>=0,
        checkpoints.c.table_index<count+len(TAIL_V52),
        (checkpoints.c.table_index<count+2)|checkpoints.c.table_index.in_((count+3,count+4))|(checkpoints.c.cursor_json=='[]'))
        .values(table_contract=V53_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index>=count,checkpoints.c.table_index+2),else_=checkpoints.c.table_index)))


def migrate_v53_checkpoints(connection):
    context.require_active();count=len(NAMESPACE_TABLES_V53)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract==V53_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index>=0,
        checkpoints.c.table_index<count+len(TAIL_V53),
        (checkpoints.c.table_index<count+2)|checkpoints.c.table_index.in_((count+3,count+4))|(checkpoints.c.cursor_json=='[]'))
        .values(table_contract=V54_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index>=count,checkpoints.c.table_index+2),else_=checkpoints.c.table_index)))


def migrate_v54_checkpoints(connection):
    context.require_active();count=len(NAMESPACE_TABLES_V54)
    connection.execute(update(checkpoints).where(checkpoints.c.table_contract==V54_TABLE_CONTRACT,
        checkpoints.c.state.in_(('PENDING','WORKING')),checkpoints.c.table_index>=0,
        checkpoints.c.table_index<count+len(TAIL_V54),
        (checkpoints.c.table_index<count+2)|checkpoints.c.table_index.in_((count+3,count+4))|(checkpoints.c.cursor_json=='[]'))
        .values(table_contract=V55_TABLE_CONTRACT,
            table_index=case((checkpoints.c.table_index>=count,checkpoints.c.table_index+1),else_=checkpoints.c.table_index)))


def _safe(active, job, row):
    if row['execution_id'] != job['execution_id']:
        raise RuntimeError('Cleanup execution mismatch')
    target, canonical = row['namespace'], active.get('capture_tenant_id') or active['tenant_id']
    if not target or target == active['tenant_id']:
        raise RuntimeError('Cannot clean the active projection namespace')
    if row['purpose'] == 'CANCEL':
        if (job['state'] != 'CANCELLING' or target != job['candidate_tenant']
                or active['tenant_id'] != job['active_tenant'] or target == canonical):
            raise RuntimeError('Invalid cancelled candidate cleanup target')
    elif row['purpose'] == 'RETIRED':
        if (job['state'] != 'COLLECTING' or target != job['active_tenant']
                or active['tenant_id'] != job['candidate_tenant']):
            raise RuntimeError('Invalid retired projection cleanup target')
    else:
        raise RuntimeError('Unknown cleanup purpose')


def _private_owner(connection, row):
    if row['purpose'] == 'CANCEL':
        from app import console_read_models as rm
        owner = connection.scalar(select(rm.control.c.tenant_id).where(rm.control.c.id == 2))
        if owner is not None and owner != row['namespace']:
            raise RuntimeError('Private control belongs to another namespace')


def cancel(engine, execution_id):
    """Record intent only; actual cleanup runs under the normal worker token."""
    context.require_active()
    from app import console_read_models as rm, console_generation_rebuild as rebuild
    from app.console_generation_admin import admitted
    with admitted(engine), rm.projection_transaction(engine) as connection:
        if not rm._lock(connection):
            raise rm.ProjectionUnavailable('Consolidação ocupada; tente novamente.')
        job = rebuild.current(connection)
        if not job or job['execution_id'] != execution_id:
            raise rm.ProjectionUnavailable('A execução de reconstrução mudou; atualize o estado.')
        if job['state'] == 'CANCELLED':
            return dict(job)
        if job['state'] not in (*rebuild.MIRRORING, 'FAILED', 'CANCELLING'):
            raise rm.ProjectionUnavailable('Essa geração não pode mais ser cancelada.')
        active = rm.state(connection)
        row = dict(execution_id=execution_id, namespace=job['candidate_tenant'], purpose='CANCEL')
        _safe(active, {**job, 'state': 'CANCELLING'}, row)
        _private_owner(connection, row)
        from app import console_cost_parent_validation as financial_validation
        financial_validation.cancel(connection, execution_id)
        if job['state'] != 'CANCELLING':
            connection.execute(checkpoints.insert().values(**row, state='PENDING', table_index=0,
                cursor_json='[]', not_before=rm.now(), created_at=rm.now(), updated_at=rm.now()))
            connection.execute(update(rebuild.jobs).where(rebuild.jobs.c.id == 1).values(
                state='CANCELLING', candidate_retry_at=None, candidate_failures=0, updated_at=rm.now()))
        return dict(rebuild.current(connection))


def _page(connection, table, namespace, cursor, limit):
    """Seek along the namespace PK, including all composite key components."""
    if not table.primary_key.columns or next(iter(table.primary_key)).name != 'tenant_id':
        raise RuntimeError('Cleanup requires a namespace-prefixed primary key')
    keys = [column for column in table.primary_key if column.name != 'tenant_id']
    if not isinstance(cursor, list) or (cursor and len(cursor) != len(keys)):
        raise RuntimeError('Invalid cleanup cursor')
    query = select(*keys if keys else [table.c.tenant_id]).where(table.c.tenant_id == namespace)
    if cursor:
        # A persisted JSON cursor no longer contains Python datetimes. Letting
        # literal inference choose VARCHAR breaks timestamp comparisons on PG
        # (and can order equal fractional timestamps incorrectly on SQLite).
        from app.console_read_facts import timestamp
        values = []
        for column, value in zip(keys, cursor):
            if isinstance(column.type, DateTime):
                value = timestamp(value)
                if value is None: raise RuntimeError('Missing cleanup timestamp cursor')
            elif isinstance(column.type, Integer) and type(value) is not int:
                raise RuntimeError('Invalid cleanup integer cursor')
            elif isinstance(column.type, String) and not isinstance(value, str):
                raise RuntimeError('Invalid cleanup text cursor')
            values.append(bindparam(None, value, type_=column.type))
        query = query.where(tuple_(*keys) > tuple_(*values))
    page = list(connection.execute(query.order_by(*keys).limit(limit)))
    if page:
        condition = table.c.tenant_id == namespace
        if keys:
            condition = condition & tuple_(*keys).in_(page)
        connection.execute(delete(table).where(condition))
    return page, list(page[-1]) if page and keys else []


def _pins(connection, job, cursor, limit):
    from app import console_generation_rebuild as rebuild
    if not isinstance(cursor, list) or len(cursor) > 1:
        raise RuntimeError('Invalid pin cleanup cursor')
    query = select(rebuild.pins.c.source_id).where(rebuild.pins.c.execution_id == job['execution_id'])
    if cursor:
        query = query.where(rebuild.pins.c.source_id > cursor[0])
    ids = list(connection.scalars(query.order_by(rebuild.pins.c.source_id).limit(limit)))
    if ids:
        connection.execute(delete(rebuild.pins).where(rebuild.pins.c.execution_id == job['execution_id'],
            rebuild.pins.c.source_id.in_(ids)))
    return ids, ids[-1:]


def advance(connection, active, job, limit):
    context.require_active()
    if not 1 <= limit <= 1000:
        raise ValueError('Invalid projection cleanup budget')
    from app import console_read_models as rm, console_generation_rebuild as rebuild
    from app.console_read_facts import timestamp
    row = connection.execute(select(checkpoints).where(
        checkpoints.c.execution_id == job['execution_id'])).mappings().one()
    _safe(active, job, row)
    _private_owner(connection, row)
    if row['table_contract'] != TABLE_CONTRACT:
        raise RuntimeError('Cleanup table contract changed; explicit checkpoint migration required')
    if row['state'] == 'DONE' or timestamp(row['not_before']) > rm.now():
        return 0
    index = row['table_index']
    if not 0 <= index < len(TABLES)+len(TAIL):
        raise RuntimeError('Invalid cleanup checkpoint')
    cursor = json.loads(row['cursor_json'])
    next_index, next_cursor, used = index, [], 1
    if index < len(TABLES):
        name = TABLES[index]
        canonical = active.get('capture_tenant_id') or active['tenant_id']
        if row['namespace'] == canonical and name in CANONICAL_PROTECTED:
            next_index += 1
        else:
            page, next_cursor = _page(connection, _table(name), row['namespace'], cursor, limit)
            used = max(1, len(page))
            next_index += len(page) < limit
    elif index == len(TABLES):
        page, next_cursor = _pins(connection, job, cursor, limit)
        used = max(1, len(page))
        next_index += len(page) < limit
    elif index == len(TABLES)+1:
        from app import console_generation_validation as validation
        if not isinstance(cursor, list) or (cursor and len(cursor) != 2):
            raise RuntimeError('Invalid validation cleanup cursor')
        table = validation.checks
        query = select(table.c.scope_type, table.c.scope_id).where(table.c.execution_id == job['execution_id'])
        if cursor:
            query = query.where(tuple_(table.c.scope_type, table.c.scope_id) > tuple_(*cursor))
        page = list(connection.execute(query.order_by(table.c.scope_type, table.c.scope_id).limit(limit)))
        if page:
            connection.execute(delete(table).where(table.c.execution_id == job['execution_id'],
                tuple_(table.c.scope_type, table.c.scope_id).in_(page)))
        next_cursor = list(page[-1]) if page else cursor
        used = max(1, len(page))
        next_index += len(page) < limit
    elif index == len(TABLES)+2:
        from app import console_generation_validation as validation
        connection.execute(update(validation.control).where(validation.control.c.execution_id == job['execution_id'])
            .values(state='CANCELLED' if row['purpose'] == 'CANCEL' else 'PROMOTED'))
        next_index += 1
    elif index in (len(TABLES)+3,len(TABLES)+4):
        if row['purpose']=='CANCEL':
            # Canonical proof jobs are never owned by the candidate slot.
            if cursor:raise RuntimeError('Unexpected cancelled raw proof cursor')
            next_index+=1
        else:
            from app import console_source_raw_closure as raw_closure
            page,next_cursor=raw_closure.retire_page(connection,active,job['active_generation'],
                'members' if index==len(TABLES)+3 else 'jobs',cursor,limit)
            used=max(1,len(page))
            next_index+=len(page)<limit
    else:
        if row['purpose'] == 'CANCEL':
            # Only the fixed private slot, never root id=1, may be removed.
            connection.execute(delete(rm.control).where(rm.control.c.id == 2,
                rm.control.c.tenant_id == row['namespace']))
        connection.execute(update(rebuild.jobs).where(rebuild.jobs.c.id == 1).values(
            state='CANCELLED' if row['purpose'] == 'CANCEL' else 'SUCCEEDED',
            candidate_retry_at=None, candidate_failures=0, error_code=None, updated_at=rm.now()))
        connection.execute(update(checkpoints).where(checkpoints.c.execution_id == job['execution_id'])
            .values(state='DONE', updated_at=rm.now()))
        # Keep at most twenty recent cleanup outcomes, without a global COUNT.
        excess = list(connection.scalars(select(checkpoints.c.execution_id).where(checkpoints.c.state == 'DONE')
            .order_by(checkpoints.c.updated_at.desc(), checkpoints.c.execution_id).limit(21)))
        if len(excess) > 20:
            connection.execute(delete(checkpoints).where(checkpoints.c.execution_id == excess[-1]))
            from app import console_generation_validation as validation
            connection.execute(delete(validation.control).where(validation.control.c.execution_id == excess[-1]))
            from app import console_cost_parent_state as financial
            connection.execute(delete(financial.comparisons).where(financial.comparisons.c.execution_id == excess[-1]))
        return 1
    connection.execute(update(checkpoints).where(checkpoints.c.execution_id == job['execution_id']).values(
        state='WORKING', table_index=next_index, cursor_json=rm.dumps(next_cursor) if next_index == index else '[]',
        updated_at=rm.now()))
    return used


def finished(connection, execution_id):
    return connection.scalar(select(checkpoints.c.state).where(
        checkpoints.c.execution_id == execution_id)) == 'DONE'


def ready(connection, execution_id):
    from app import console_read_models as rm
    from app.console_read_facts import timestamp
    row = connection.execute(select(checkpoints.c.state, checkpoints.c.not_before).where(
        checkpoints.c.execution_id == execution_id)).first()
    return row is None or (row.state != 'DONE' and timestamp(row.not_before) <= rm.now())
