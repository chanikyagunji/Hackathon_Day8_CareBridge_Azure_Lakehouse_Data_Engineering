-- Portable SQL: runs on the local serving database (SQLite) and is written for Azure SQL too.
-- Views/tables are the published Gold layer. Patient identifiers are pseudonyms.

-- name: q1_daily_appointments
SELECT a.business_date, c.clinic_name, c.city, a.booking_channel, COUNT(*) AS appointments
FROM fact_appointment a
JOIN dim_clinic_history c ON c.clinic_id = a.clinic_id AND c.current_flag = 1
GROUP BY a.business_date, c.clinic_name, c.city, a.booking_channel
ORDER BY a.business_date DESC, c.clinic_name, a.booking_channel;

-- name: q2_outcome_rates
SELECT clinic_id, COUNT(*) AS appointments,
  ROUND(100.0 * SUM(CASE WHEN appointment_status = 'COMPLETED' THEN 1 ELSE 0 END) / COUNT(*), 2) AS completion_pct,
  ROUND(100.0 * SUM(CASE WHEN appointment_status = 'CANCELLED' THEN 1 ELSE 0 END) / COUNT(*), 2) AS cancellation_pct,
  ROUND(100.0 * SUM(CASE WHEN appointment_status = 'NO_SHOW' THEN 1 ELSE 0 END) / COUNT(*), 2) AS no_show_pct
FROM fact_appointment GROUP BY clinic_id ORDER BY clinic_id;

-- name: q3_monthly_revenue
SELECT month_key, clinic_id, ROUND(SUM(gross_amount), 2) AS gross_revenue,
  ROUND(SUM(discount_amount), 2) AS discounts, ROUND(SUM(net_amount), 2) AS net_revenue
FROM fact_billing WHERE bill_status <> 'CANCELLED'
GROUP BY month_key, clinic_id ORDER BY month_key, clinic_id;

-- name: q4_payment_reconciliation
SELECT clinic_id, payment_state, COUNT(*) AS bills, ROUND(SUM(due_amount), 2) AS due,
  ROUND(SUM(paid_amount), 2) AS paid, ROUND(SUM(balance), 2) AS balance
FROM bill_reconciliation WHERE payment_state <> 'PAID'
GROUP BY clinic_id, payment_state ORDER BY clinic_id, payment_state;

-- name: q5_visit_frequency
SELECT patient_key, COUNT(*) AS visits, MIN(business_date) AS first_visit, MAX(business_date) AS last_visit
FROM fact_visit GROUP BY patient_key HAVING COUNT(*) >= 10 ORDER BY visits DESC, patient_key;

-- name: q6_clinic_scorecard
WITH a AS (SELECT clinic_id, COUNT(*) AS appointments,
             SUM(CASE WHEN appointment_status = 'NO_SHOW' THEN 1 ELSE 0 END) AS no_shows
           FROM fact_appointment GROUP BY clinic_id),
     v AS (SELECT clinic_id, COUNT(*) AS visits FROM fact_visit GROUP BY clinic_id),
     b AS (SELECT clinic_id, COUNT(*) AS bills, SUM(net_amount) AS net_revenue
           FROM fact_billing WHERE bill_status <> 'CANCELLED' GROUP BY clinic_id)
SELECT a.clinic_id, a.appointments, v.visits, b.bills,
  ROUND(100.0 * a.no_shows / a.appointments, 2) AS no_show_pct,
  ROUND(b.net_revenue, 2) AS net_revenue, ROUND(1.0 * b.net_revenue / v.visits, 2) AS net_revenue_per_visit
FROM a LEFT JOIN v ON v.clinic_id = a.clinic_id LEFT JOIN b ON b.clinic_id = a.clinic_id
ORDER BY a.clinic_id;

-- name: q7_dimension_as_of
-- Clinic attributes valid on a chosen date (parameter :as_of, 'YYYY-MM-DD HH:MM:SS').
SELECT clinic_id, clinic_name, city, region, effective_from, effective_to
FROM dim_clinic_history
WHERE effective_from <= :as_of AND (effective_to IS NULL OR effective_to > :as_of) AND is_deleted = 0
ORDER BY clinic_id;
