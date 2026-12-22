"""Confirmation gate: rewinding offsets or deleting a topic replays or
destroys history for every consumer, so a named human with the right
role must approve the exact action. Routine reads/produces are free.
"""

APPROVER_ROLES = {"platform_lead", "data_lead"}
GATED_ACTIONS = {"rewind_offsets", "delete_topic", "purge_registry"}


def check_gate(action, approver=None, role=None, approved_action=None):
    if action not in GATED_ACTIONS:
        return True, "routine action; no gate required"
    if not approver:
        return False, "approval_missing: a named human must approve"
    if role not in APPROVER_ROLES:
        return False, f"role_not_allowed: {role} cannot approve {action}"
    if approved_action != action:
        return False, "approval_mismatch: approval was for a different action"
    return True, f"approved by {approver} ({role})"
