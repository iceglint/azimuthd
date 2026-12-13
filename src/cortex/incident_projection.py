"""Shared durable incident selection; no deployment sink dependencies."""

# One observation per Outbox incident generation and terminal code.
# A legacy acknowledgement for the same code already satisfies this predicate.
PENDING_OUTBOX_FAILURES = """
    FROM incidents i JOIN deliveries d ON d.delivery_id=substr(i.incident_key,10)
    WHERE i.incident_key LIKE 'delivery:%' AND i.resolved IS NULL
        AND d.state='delivery_failed'
        AND NOT EXISTS (SELECT 1 FROM json_each(i.public_refs) r WHERE r.key=i.code)
"""

