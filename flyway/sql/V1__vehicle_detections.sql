CREATE TABLE vehicle_detections (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE,
    schema_version INTEGER NOT NULL CHECK (schema_version = 1),
    detected_at TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    camera_id TEXT NOT NULL,
    latitude DOUBLE PRECISION NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    direction TEXT NOT NULL CHECK (direction IN ('N', 'S', 'E', 'W')),
    plate TEXT NOT NULL,
    plate_confidence DOUBLE PRECISION NOT NULL CHECK (plate_confidence BETWEEN 0 AND 1),
    vehicle_type TEXT NOT NULL,
    brand TEXT NOT NULL,
    model TEXT NOT NULL,
    color TEXT NOT NULL,
    attributes_confidence DOUBLE PRECISION NOT NULL CHECK (attributes_confidence BETWEEN 0 AND 1)
);
CREATE INDEX ix_detections_camera_date ON vehicle_detections (camera_id, detected_at);
CREATE INDEX ix_detections_plate_date ON vehicle_detections (plate, detected_at);
