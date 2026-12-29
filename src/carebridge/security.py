"""SIMULATED access control, mirroring the Entra ID / RBAC design in docs/security_governance.md.

This checks the role model; it is not a security boundary. Anyone with file
system access to the local lake can bypass it. In Azure, RBAC/ACLs and SQL
permissions enforce the same matrix.
"""
import sqlite3

ZONES = {
    "sp-ingestion": {"landing": "rw", "bronze": "rw", "_control": "rw"},
    "sp-transform": {"landing": "r", "bronze": "r", "silver": "rw", "gold": "rw", "quarantine": "rw", "_control": "rw"},
    "grp-analyst-readonly": {"serving": "r"},
}


def check_zone(role, zone, mode="r"):
    if mode not in ZONES.get(role, {}).get(zone, ""):
        raise PermissionError(f"{role} is denied {'write' if mode == 'w' else 'read'} on zone '{zone}'")


def analyst_connection(db):
    """Read-only connection: only published serving tables can be read."""
    from .serving import TABLES
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)

    def authorise(action, arg1, arg2, dbname, source):
        if action in (sqlite3.SQLITE_SELECT, sqlite3.SQLITE_FUNCTION, sqlite3.SQLITE_RECURSIVE):
            return sqlite3.SQLITE_OK
        if action == sqlite3.SQLITE_READ and arg1 in TABLES:
            return sqlite3.SQLITE_OK
        return sqlite3.SQLITE_DENY

    con.set_authorizer(authorise)
    return con


def demonstrate(db):
    results = []
    for zone in ("landing", "bronze", "silver", "serving"):
        try:
            check_zone("grp-analyst-readonly", zone)
            results.append({"attempt": f"analyst reads {zone}", "outcome": "ALLOWED"})
        except PermissionError as e:
            results.append({"attempt": f"analyst reads {zone}", "outcome": "DENIED", "detail": str(e)})
    con = analyst_connection(db)
    for sql in ("SELECT COUNT(*) FROM fact_visit", "SELECT full_name FROM dim_patient_history",
                "DELETE FROM fact_billing", "SELECT * FROM sqlite_master"):
        try:
            con.execute(sql).fetchall()
            results.append({"attempt": sql, "outcome": "ALLOWED"})
        except sqlite3.Error as e:
            results.append({"attempt": sql, "outcome": "DENIED", "detail": str(e)})
    cols = {r[1] for t in ("dim_patient_history", "fact_visit") for r in sqlite3.connect(db).execute(f"PRAGMA table_info({t})")}
    results.append({"attempt": "sensitive columns present in serving output",
                    "outcome": sorted(cols & {"full_name", "date_of_birth", "patient_id"}) or "NONE"})
    return results
