# MonsterMQ Core · REST operation reference

[Manual](README.md) · Core 1.8.37

The paths below include the base `/api/v1`. Supply a bearer token or supported HTTP Basic credentials over TLS where required. Login accepts a JSON object with `username` and `password`. Each endpoint lists its documented parameters and response codes. Additional authorization, proxy or transport errors are possible.

## MonsterMQ Core · POST /api/v1/login

Authenticate and get JWT token.

Request media types include `application/json`.

| HTTP | Meaning | Response |
|---|---|---|
| 200 | Login successful | object |
| 400 | Invalid request | ErrorResponse |
| 401 | Authentication required | ErrorResponse |

## MonsterMQ Core · POST /api/v1/topics/{topic}

Publish message (raw body).

| Parameter | Location | Type | Meaning |
|---|---|---|---|
| `topic` | path (required) | string | Exact MQTT publish topic. |
| `qos` | query | 0 / 1 / 2 | QoS level (0, 1, or 2). Default 0. |
| `retain` | query | boolean | Retain flag. Default false. |

Request media types include `application/octet-stream`, `text/plain`, `application/json`.

| HTTP | Meaning | Response |
|---|---|---|
| 200 | Message published successfully | SuccessResponse |
| 401 | Authentication required | ErrorResponse |
| 403 | Insufficient permissions (ACL check failed) | ErrorResponse |

## MonsterMQ Core · PUT /api/v1/topics/{topic}

Publish message (inline).

| Parameter | Location | Type | Meaning |
|---|---|---|---|
| `topic` | path (required) | string | Exact MQTT publish topic. |
| `payload` | query (required) | string | Message payload as string |
| `qos` | query | 0 / 1 / 2 | QoS level (0, 1, or 2). Default 0. |
| `retain` | query | boolean | Retain flag. Default false. |

| HTTP | Meaning | Response |
|---|---|---|
| 200 | Message published successfully | SuccessResponse |
| 401 | Authentication required | ErrorResponse |
| 403 | Insufficient permissions (ACL check failed) | ErrorResponse |

## MonsterMQ Core · GET /api/v1/topics/{topic}

Read topic data.

| Parameter | Location | Type | Meaning |
|---|---|---|---|
| `topic` | path (required) | string | MQTT name or URL-encoded filter. |
| `retained` | query | boolean | Read from broker's retained store (presence triggers retained mode) |
| `group` | query | string | Archive group name (defaults to "Default") |
| `raw` | query | boolean | Return the raw MQTT payload for exactly one retained or last-value match. Presence (`?raw`) is equivalent to `?raw=true`. Not supported for history reads. Default false. |
| `start` | query | string (date-time) | History start time (ISO 8601, e.g. 2024-01-01T00:00:00Z) |
| `end` | query | string (date-time) | History end time (ISO 8601) |
| `limit` | query | integer | Maximum number of history records to return. Default 1000. |

| HTTP | Meaning | Response |
|---|---|---|
| 200 | Topic data | TopicDataResponse, string (binary) |
| 400 | Invalid request | ErrorResponse |
| 401 | Authentication required | ErrorResponse |
| 403 | Insufficient permissions (ACL check failed) | ErrorResponse |
| 404 | Archive group not found | ErrorResponse |

## MonsterMQ Core · POST /api/v1/write

Bulk publish messages.

Request media types include `application/json`.

| HTTP | Meaning | Response |
|---|---|---|
| 200 | Messages published | BulkWriteResponse |
| 400 | Invalid request | ErrorResponse |
| 401 | Authentication required | ErrorResponse |
| 403 | Insufficient permissions (ACL check failed) | ErrorResponse |

## MonsterMQ Core · POST /api/v1/write/influx

InfluxDB Line Protocol ingestion.

| Parameter | Location | Type | Meaning |
|---|---|---|---|
| `format` | query | simple / json | Format to use (`simple` or `json`). Default "simple". |
| `base` | query | string | Base topic prefix |
| `qos` | query | 0 / 1 / 2 | QoS level (0, 1, or 2). Default 0. |
| `retain` | query | boolean | Retain flag. Default false. |

Request media types include `text/plain`.

| HTTP | Meaning | Response |
|---|---|---|
| 204 | Messages published (InfluxDB compatible success) | — |
| 200 | Partially published with errors | BulkWriteResponse |
| 400 | Invalid request | ErrorResponse |
| 401 | Authentication required | ErrorResponse |
| 403 | Insufficient permissions (ACL check failed) | ErrorResponse |

## MonsterMQ Core · GET /api/v1/subscribe

Subscribe via Server-Sent Events.

| Parameter | Location | Type | Meaning |
|---|---|---|---|
| `topic` | query (required) | array of string | MQTT topic filter(s) to subscribe to (repeat for multiple) |

| HTTP | Meaning | Response |
|---|---|---|
| 200 | SSE event stream | string |
| 400 | Invalid request | ErrorResponse |
| 401 | Authentication required | ErrorResponse |
| 403 | Insufficient permissions (ACL check failed) | ErrorResponse |

## MonsterMQ Core REST · SuccessResponse

| Field | Type | Details |
|---|---|---|
| `success` | boolean | — |
| `topic` | string | — |

## MonsterMQ Core REST · ErrorResponse

| Field | Type | Details |
|---|---|---|
| `error` | string | — |

## MonsterMQ Core REST · TopicMessage

| Field | Type | Details |
|---|---|---|
| `topic` | string | — |
| `value` | string | — |
| `timestamp` | string (date-time) | — |
| `qos` | integer | — |
| `retain` | boolean | — |

## MonsterMQ Core REST · TopicDataResponse

| Field | Type | Details |
|---|---|---|
| `messages` | array of TopicMessage | — |

## MonsterMQ Core REST · BulkWriteRequest

| Field | Type | Details |
|---|---|---|
| `messages` | array of object | Each row requires topic and value. Qos and retain are optional. |
| `records` | array of array of value | Rows in [topic, value, qos, retain] order. The last two values are optional. |

## MonsterMQ Core REST · BulkWriteResponse

| Field | Type | Details |
|---|---|---|
| `success` | boolean | — |
| `count` | integer | — |

## Related guides

- [Applications and automation](applications.md)
- [Users, ACLs and TLS](security.md)
- [REST API](../rest-api.md)
