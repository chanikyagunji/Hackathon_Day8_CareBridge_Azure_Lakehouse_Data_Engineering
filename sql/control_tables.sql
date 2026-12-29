-- Azure SQL control schema used by the ADF pipelines. NOT deployed or executed.
CREATE SCHEMA ctl;
GO
CREATE TABLE ctl.source_config (
  source_name varchar(60) PRIMARY KEY, source_type varchar(10) NOT NULL,      -- 'sql' | 'file'
  source_object varchar(200) NOT NULL, format varchar(20) NOT NULL,
  load_type varchar(12) NOT NULL, watermark_column varchar(60) NULL,
  lookback_hours int NOT NULL DEFAULT 24, enabled bit NOT NULL DEFAULT 1);
CREATE TABLE ctl.watermark (source_name varchar(60) PRIMARY KEY, committed_value datetime2 NOT NULL);
CREATE TABLE ctl.batch_window (batch_id varchar(60), source_name varchar(60),
  window_start datetime2, window_end datetime2, PRIMARY KEY (batch_id, source_name));
CREATE TABLE ctl.run_log (id bigint IDENTITY PRIMARY KEY, run_id varchar(60), batch_id varchar(60),
  source_name varchar(60), status varchar(12), rows_copied bigint, error_message nvarchar(4000),
  logged_at datetime2 DEFAULT sysutcdatetime());
GO
-- Window = (committed watermark - lookback, now]. Stored per batch so a rerun reuses it.
CREATE PROCEDURE ctl.usp_get_window @source_name varchar(60), @batch_id varchar(60) AS
BEGIN
  SET NOCOUNT ON;
  IF NOT EXISTS (SELECT 1 FROM ctl.batch_window WHERE batch_id = @batch_id AND source_name = @source_name)
    INSERT ctl.batch_window
    SELECT @batch_id, c.source_name,
           COALESCE(DATEADD(hour, -c.lookback_hours, w.committed_value), '1900-01-01'), sysdatetime()
    FROM ctl.source_config c LEFT JOIN ctl.watermark w ON w.source_name = c.source_name
    WHERE c.source_name = @source_name;
  SELECT CONVERT(varchar(27), window_start, 121) AS window_start, CONVERT(varchar(27), window_end, 121) AS window_end
  FROM ctl.batch_window WHERE batch_id = @batch_id AND source_name = @source_name;
END
GO
CREATE PROCEDURE ctl.usp_log_run @run_id varchar(60), @batch_id varchar(60), @source_name varchar(60),
  @status varchar(12), @rows_copied bigint, @error_message nvarchar(4000) = NULL AS
  INSERT ctl.run_log (run_id, batch_id, source_name, status, rows_copied, error_message)
  VALUES (@run_id, @batch_id, @source_name, @status, @rows_copied, @error_message);
GO
-- Called only after Gold publication succeeds. Never moves a watermark backwards.
CREATE PROCEDURE ctl.usp_commit_watermarks @batch_id varchar(60) AS
  MERGE ctl.watermark AS t
  USING (SELECT source_name, window_end FROM ctl.batch_window WHERE batch_id = @batch_id) AS s
  ON t.source_name = s.source_name
  WHEN MATCHED AND s.window_end > t.committed_value THEN UPDATE SET committed_value = s.window_end
  WHEN NOT MATCHED THEN INSERT (source_name, committed_value) VALUES (s.source_name, s.window_end);
GO
INSERT ctl.source_config (source_name, source_type, source_object, format, load_type, watermark_column) VALUES
 ('clinics','sql','ops.clinics','table','full',NULL),
 ('patients','sql','ops.patients','table','incremental','updated_at'),
 ('appointments','sql','ops.appointments','table','incremental','updated_at'),
 ('partner_appointments','file','partner_appointments','csv','incremental','modified_on'),
 ('visits','sql','ops.visits','table','incremental','visit_datetime'),
 ('billing','sql','ops.billing','table','incremental','updated_at'),
 ('payments','file','payments','csv','incremental','payment_datetime');
