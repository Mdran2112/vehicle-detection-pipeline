# Event Format

The generator publishes JSON messages to the NATS subject:

```text
camera.events.vehicle
```

The subject can be changed when running the generator.

Each NATS message contains a single vehicle detection event encoded as UTF-8 JSON.

## Example

```json
{
  "event_id": "12ab604a-36ca-4c6f-90d9-4e2ee6137a20",
  "schema_version": 1,
  "detected_at": "2026-08-17T21:14:53.281Z",
  "camera": {
    "camera_id": "CAM_003",
    "latitude": -34.6469,
    "longitude": -58.6302,
    "direction": "W"
  },
  "plate": {
    "text": "AB123CD",
    "confidence": 0.9471
  },
  "vehicle": {
    "type": "car",
    "brand": "Toyota",
    "model": "Corolla",
    "color": "white",
    "attributes_confidence": 0.8914
  }
}
```

## Fields

| Field                           | Type          | Description                                                     |
| ------------------------------- | ------------- | --------------------------------------------------------------- |
| `event_id`                      | string (UUID) | Unique identifier assigned to the detection event.              |
| `schema_version`                | integer       | Version of the event contract. Current version: `1`.            |
| `detected_at`                   | string        | Detection timestamp in UTC, ISO-8601 format.                    |
| `camera.camera_id`              | string        | Camera identifier.                                              |
| `camera.latitude`               | number        | Camera latitude.                                                |
| `camera.longitude`              | number        | Camera longitude.                                               |
| `camera.direction`              | string        | Approximate monitored direction (`N`, `S`, `E`, `W`).           |
| `plate.text`                    | string        | Detected license plate. Synthetic data in the generator.        |
| `plate.confidence`              | number        | Confidence of the plate recognition, in `[0, 1]`.               |
| `vehicle.type`                  | string        | Vehicle class.                                                  |
| `vehicle.brand`                 | string        | Estimated vehicle brand.                                        |
| `vehicle.model`                 | string        | Estimated vehicle model.                                        |
| `vehicle.color`                 | string        | Estimated vehicle color.                                        |
| `vehicle.attributes_confidence` | number        | Confidence associated with the vehicle attributes, in `[0, 1]`. |

## Contract considerations

* `event_id` uniquely identifies a detection event.
* `schema_version` identifies the version of the event contract and should be considered when processing incoming messages.
* `detected_at` represents when the simulated detection occurred, not when the message was consumed.
* Confidence values are represented as floating-point numbers between `0` and `1`.
* Camera coordinates use latitude and longitude in decimal degrees.
* Consumers should not depend on JSON field ordering.
* Consumers should not assume that future versions of the contract will contain exactly the same set of fields.

## Notes

* All generated data is synthetic and does not represent real people, vehicles or license plates.
* The generator may produce detections for the same synthetic vehicle at different cameras over time.
* Future versions of the contract may introduce additional fields or evolve existing structures.
* The repository includes `examples/print_events.py` as a minimal reference for connecting to NATS and inspecting received messages. It is provided only for verification purposes and does not define the expected architecture of the candidate's solution.
