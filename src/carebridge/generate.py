"""Deterministic synthetic source data with deliberate defects. No real people.

day1 = initial state of every source; day2 = next day's state (new rows,
updates, late billing corrections, duplicates) plus CDC events.
"""
import csv, json, random, shutil
from datetime import date, datetime, timedelta
from pathlib import Path

TS = "%Y-%m-%d %H:%M:%S"
CITIES = ["Tirupati", "Nellore", "Chittoor", "Kadapa", "Vellore"]


def _write(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def generate(out, scale=1.0, seed=42):
    out = Path(out)
    shutil.rmtree(out, ignore_errors=True)
    r = random.Random(seed)
    n_pat, n_appt = int(3000 * scale), int(16000 * scale)
    asof1, asof2 = datetime(2026, 12, 27, 23, 0), datetime(2026, 12, 28, 23, 0)
    start = datetime(2026, 1, 1)

    clinics = [{"clinic_id": f"C{i:02d}", "clinic_name": f"CareBridge Clinic {i}", "city": CITIES[i % 5],
                "region": "SOUTH" if i % 2 else "EAST", "active_flag": "Y"} for i in range(1, 9)]

    def patient(i, updated):
        reg = date(2024, 1, 1) + timedelta(days=r.randrange(700))
        return {"patient_id": f"P{i:06d}", "full_name": f"Synthetic Patient {i:06d}",
                "date_of_birth": str(date(1945, 1, 1) + timedelta(days=r.randrange(27000))),
                "city": r.choice(CITIES), "registration_date": str(reg),
                "source_system": r.choice(["OPS_SQL", "CSV_EXPORT"]), "updated_at": updated.strftime(TS)}

    patients = [patient(i, start + timedelta(hours=r.randrange(24 * 300))) for i in range(1, n_pat + 1)]

    appts, partner, visits, bills, payments = [], [], [], [], []

    def add_appt(i, when, updated, status):
        pid, cid = r.randrange(1, n_pat + 1), r.randrange(1, 9)
        aid = f"A{i:07d}"
        if i % 8 == 0:  # partner feed: other names, UTC, dd/MM/yyyy, short codes, odd ids
            code = {"COMPLETED": "C", "CANCELLED": "X", "NO_SHOW": "NS", "BOOKED": "B"}[status]
            partner.append({"appt_ref": aid.lower(), "pat_ref": f"pat-{pid}", "facility_code": f"clinic_{cid}",
                            "appt_time": (when - timedelta(hours=5, minutes=30)).strftime("%d/%m/%Y %H:%M"),
                            "state": code, "channel": "partner",
                            "modified_on": (updated - timedelta(hours=5, minutes=30)).strftime("%d/%m/%Y %H:%M")})
        else:
            raw = r.choice({"COMPLETED": ["COMPLETED", "completed", "Done"], "CANCELLED": ["CANCELLED", "Canceled"],
                            "NO_SHOW": ["NO_SHOW", "NoShow"], "BOOKED": ["BOOKED"]}[status])
            appts.append({"appointment_id": aid, "patient_id": f"P{pid:06d}", "clinic_id": f"C{cid:02d}",
                          "appointment_datetime": when.strftime(TS), "appointment_status": raw,
                          "booking_channel": r.choice(["app", "web", "phone", "walk_in"]),
                          "updated_at": updated.strftime(TS)})
        return aid, f"P{pid:06d}", f"C{cid:02d}"

    def add_visit(aid, pid, cid, when):
        v = f"V{len(visits) + 1:07d}"
        visits.append({"visit_id": v, "appointment_id": aid, "patient_id": pid, "clinic_id": cid,
                       "visit_datetime": when.strftime(TS), "visit_type": r.choice(["CONSULT", "DIAGNOSTIC", "FOLLOW_UP"]),
                       "visit_status": "COMPLETED"})
        return v

    def add_bill(visit_id, when, updated):
        b = f"B{len(bills) + 1:07d}"
        gross = r.randrange(300, 5000)
        disc = r.choice([0, 0, 0, 50, 100])
        net = gross - disc
        bills.append({"bill_id": b, "visit_id": visit_id, "bill_date": str(when.date()), "gross_amount": f"{gross:.2f}",
                      "discount_amount": f"{disc:.2f}", "net_amount": f"{net:.2f}", "bill_status": "ISSUED",
                      "updated_at": updated.strftime(TS)})
        kind = r.random()
        if kind < 0.85:
            add_payment(b, net, when + timedelta(hours=1))
        elif kind < 0.90:
            add_payment(b, net // 2, when + timedelta(hours=1))
        elif kind < 0.92:
            add_payment(b, net + 100, when + timedelta(hours=1))

    def add_payment(bill_id, amount, when, status="SUCCESS"):
        n = len(payments) + 1
        payments.append({"payment_id": f"PM{n:07d}", "bill_id": bill_id, "payment_datetime": when.strftime(TS),
                         "payment_amount": f"{amount:.2f}", "payment_status": status,
                         "payment_reference": f"SYNTH-REF-{n:07d}"})

    for i in range(1, n_appt + 1):
        when = start + timedelta(minutes=r.randrange(int((asof1 - start).total_seconds() // 60) - 600))
        status = r.choices(["COMPLETED", "CANCELLED", "NO_SHOW"], [78, 13, 9])[0]
        aid, pid, cid = add_appt(i, when, when + timedelta(minutes=30), status)
        if status == "COMPLETED" and r.random() < 0.9:
            v = add_visit(aid, pid, cid, when + timedelta(minutes=10))
            if r.random() < 0.65:
                add_bill(v, when + timedelta(minutes=45), when + timedelta(minutes=50))

    # Deliberate defects (rejects and duplicates) in the first extract
    good = appts[0]
    appts += [dict(good, appointment_id="", updated_at=good["updated_at"]),
              dict(good, appointment_id="A9000001", appointment_datetime="31-02-2026"),
              dict(good, appointment_id="A9000002", clinic_id="C99"),
              dict(good, appointment_id="A9000003", appointment_status="???")]
    appts += [dict(a) for a in r.sample(appts[:-4], 40)]  # exact duplicates
    bills.append(dict(bills[0], bill_id="B9000001", gross_amount="-10.00", net_amount="-10.00"))
    bills.append(dict(bills[1], bill_id="B9000002", net_amount="1.00"))

    def dump(day):
        d = out / day
        for name, rows in [("clinics", clinics), ("patients", patients), ("appointments", appts),
                           ("partner_appointments", partner), ("visits", visits), ("billing", bills),
                           ("payments", payments)]:
            _write(d / f"{name}.csv", rows)

    dump("day1")
    (out / "day1" / "cdc_changes.json").write_text("[]")

    # ---- day 2 -----------------------------------------------------------
    patients += [patient(i, asof2) for i in range(n_pat + 1, n_pat + 51)]
    for k in range(1, int(300 * scale) + 1):
        when = asof1 + timedelta(minutes=r.randrange(60, 1300))
        aid, pid, cid = add_appt(n_appt + k, when, when + timedelta(minutes=5), "COMPLETED")
        v = add_visit(aid, pid, cid, when + timedelta(minutes=10))
        add_bill(v, when + timedelta(minutes=30), when + timedelta(minutes=35))
    # late billing corrections for old, already loaded bills
    for b in bills[10:35]:
        gross, disc = float(b["gross_amount"]), float(b["discount_amount"]) + 100
        b.update(discount_amount=f"{disc:.2f}", net_amount=f"{gross - disc:.2f}", bill_status="CORRECTED",
                 updated_at=(asof2 - timedelta(hours=2)).strftime(TS))
    bills.extend(dict(b) for b in bills[10:20])  # corrections delivered twice
    dump("day2")

    def ev(entity, key, op, seq, ts, **payload):
        return {"entity": entity, "business_key": key, "operation": op, "source_sequence": seq,
                "event_timestamp": ts, "payload": payload}

    # Laboratory feed: used to demonstrate config-only onboarding of a new source.
    _write(out / "day2" / "lab_results.csv", [
        {"lab_id": f"L{i:06d}", "visit_id": v["visit_id"], "test_code": r.choice(["CBC", "LIPID", "HBA1C"]),
         "result_status": r.choice(["FINAL", "PENDING"]), "reported_at": v["visit_datetime"]}
        for i, v in enumerate(visits[:500], 1)])

    cdc = [ev("patient", "P000001", "UPDATE", 101, "2026-12-28 09:00:00", city="Vellore"),
           ev("patient", "P000001", "UPDATE", 102, "2026-12-28 15:00:00", city="Kadapa"),
           ev("patient", "P000002", "DELETE", 103, "2026-12-28 10:00:00"),
           ev("patient", "P999001", "INSERT", 104, "2026-12-28 11:00:00", full_name="Synthetic Patient 999001",
              date_of_birth="1990-01-01", city="Tirupati", registration_date="2026-12-28"),
           ev("clinic", "C03", "UPDATE", 201, "2026-12-28 08:00:00", region="WEST"),
           ev("clinic", "C09", "INSERT", 202, "2026-12-28 08:30:00", clinic_name="CareBridge Clinic 9",
              city="Nellore", region="SOUTH", active_flag="Y")]
    cdc.append(dict(cdc[0]))  # duplicate delivery
    (out / "day2" / "cdc_changes.json").write_text(json.dumps(cdc, indent=2))
    return out
