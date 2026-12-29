-- Unity Catalog permission design. NOT executed.
GRANT USE CATALOG ON CATALOG carebridge TO `grp-carebridge-analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA carebridge.gold TO `grp-carebridge-analysts`;
-- No grants on bronze, silver or quarantine: access is denied by default.
GRANT USE CATALOG ON CATALOG carebridge TO `id-carebridge-transform`;
GRANT USE SCHEMA, SELECT ON SCHEMA carebridge.bronze TO `id-carebridge-transform`;
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA carebridge.silver TO `id-carebridge-transform`;
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA carebridge.gold TO `id-carebridge-transform`;
