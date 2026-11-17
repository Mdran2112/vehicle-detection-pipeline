ALTER TABLE vehicle_detections
    DROP CONSTRAINT vehicle_detections_schema_version_check,
    ADD CONSTRAINT vehicle_detections_schema_version_check CHECK (schema_version >= 1);
