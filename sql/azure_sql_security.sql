-- Azure SQL serving security. Design only: NOT executed.
-- Gold serving tables already contain pseudonymous patient_key and no name or date of birth.
CREATE SCHEMA rpt;
GO
CREATE ROLE rpt_reader;
CREATE ROLE rpt_loader;
GRANT SELECT ON SCHEMA::rpt TO rpt_reader;
GRANT SELECT, INSERT, UPDATE, DELETE ON SCHEMA::rpt TO rpt_loader;
-- Members are Entra ID identities, never SQL passwords.
CREATE USER [grp-carebridge-analysts] FROM EXTERNAL PROVIDER;
CREATE USER [id-carebridge-transform] FROM EXTERNAL PROVIDER;
ALTER ROLE rpt_reader ADD MEMBER [grp-carebridge-analysts];
ALTER ROLE rpt_loader ADD MEMBER [id-carebridge-transform];
-- If a restricted copy of identified data must ever live in Azure SQL, isolate and mask it.
CREATE SCHEMA restricted;
GO
CREATE TABLE restricted.patient (
  patient_id varchar(10) PRIMARY KEY,
  full_name nvarchar(100) MASKED WITH (FUNCTION = 'default()') NULL,
  date_of_birth date MASKED WITH (FUNCTION = 'default()') NULL);
DENY SELECT ON SCHEMA::restricted TO rpt_reader;
