# Task 3 — Scalable Notification System

This project outlines the architecture for a large-scale, highly available notification system. The system receives events from upstream microservices (Order Service, Messaging Service, etc.) and reliably delivers notifications via multiple channels:

- In-app notifications (stored and shown later)
- Push notifications (mobile: FCM/APNS)
- Email notifications

Assumptions:
- 20 million daily active users (DAU)
- 100 million notifications per day (~1157/sec on average)
- Must handle traffic spikes
- Eventual consistency is acceptable

## 1. System Overview

At a high level:

1. Upstream services emit domain events.
2. A Notification Platform consumes events, resolves recipients, checks user preferences (opt-outs / Do-Not-Disturb), applies rate limiting, and avoids duplicates.
3. Delivery is asynchronous via queues and channel-specific workers.
4. In-app notifications are persisted to a scalable store and can be delivered in real-time to connected clients via WebSocket/SSE.

Key requirements covered:
- Multi-channel delivery (in-app, push, email)
- Store in-app notifications
- Respect user preferences
- Retries with backoff + DLQ
- Deduplication (idempotency)
- Basic rate limiting (don’t spam)
- High availability, scalability, low latency, fault tolerance

## 2. Architecture Diagram

Mermaid diagram:

```mermaid
flowchart TD
  %% ===== Upstream =====
  subgraph UP[Upstream Services]
    direction LR
    S1[Order Service]
    S2[Message Service]
    S3[User Service]
  end

  %% ===== Platform =====
  subgraph NP[Notification Platform]
    direction TB
    API["API Gateway / Load\nBalancer\n(Auth + Rate Limiting)"]
    NS[Notification Service]
    Cache[("Redis: User Prefs + Rate\nLimits + Idempotency")]
    Q["Message Queue\nKafka / RabbitMQ"]

    subgraph W[Workers]
      direction LR
      PushW[Push Notification Worker]
      EmailW[Email Worker]
      InAppW[In-App Worker]
      RetryQ[Dead Letter / Retry Queue]
    end

    DB[("Cassandra: Notifications\nStore")]

    API --> NS
    NS <--> Cache
    NS -->|Publish| Q

    Q -->|Consume| PushW
    Q -->|Consume| EmailW
    Q -->|Consume| InAppW

    PushW -.->|Fails| RetryQ
    EmailW -.->|Fails| RetryQ
    InAppW -.->|Fails| RetryQ
    RetryQ -.->|Re-queue| Q

    InAppW --> DB
  end

  %% ===== Delivery =====
  subgraph TP[Third-Party / Delivery]
    direction LR
    APNS[APNs / FCM]
    SES[Email Service / SendGrid]
    WS[WebSocket / SSE Cluster]
  end

  UserDev[User Devices]

  %% ===== Cross-subgraph edges =====
  S1 -->|Send Event| API
  S2 -->|Send Event| API
  S3 -->|Send Event| API

  PushW --> APNS
  EmailW --> SES
  InAppW --> WS

  APNS --> UserDev
  SES --> UserDev
  WS --> UserDev

  %% ===== Styling to resemble the sample =====
  style UP fill:#fff9d6,stroke:#d6c96b,stroke-width:1px
  style NP fill:#fff9d6,stroke:#d6c96b,stroke-width:1px
  style TP fill:#fff9d6,stroke:#d6c96b,stroke-width:1px

  classDef node fill:#efeaff,stroke:#6b5bd6,color:#111,stroke-width:1px
  classDef storage fill:#efeaff,stroke:#6b5bd6,color:#111,stroke-width:1px
  classDef queue fill:#efeaff,stroke:#6b5bd6,color:#111,stroke-width:1px

  class S1,S2,S3,API,NS,PushW,EmailW,InAppW,RetryQ,APNS,SES,WS,UserDev node
  class Cache,DB storage
  class Q queue
```

Architecture diagram “photo” (SVG):

![Architecture Photo](docs/architecture.svg)

Optional image export ("photo"): [docs/architecture.svg](docs/architecture.svg)

## 3. API Design

We expose RESTful APIs for creating and fetching in-app notifications.

### 3.1 Create Notification
Endpoint: `POST /v1/notifications`

Note: Typically this is an internal API; in practice many producers publish to the event bus directly.

Request:
```json
{
  "user_id": "u-12345",
  "event_type": "new_message",
  "channels": ["push", "in_app"],
  "content": {
    "title": "You received a new message",
    "body": "Hey, are we still meeting today?",
    "action_url": "myapp://messages/67890"
  },
  "idempotency_key": "evt-abcde-12345"
}
```

Response: `202 Accepted`
```json
{
  "status": "queued",
  "tracking_id": "notif-987654321"
}
```

### 3.2 Get In-App Notifications
Endpoint: `GET /v1/users/{user_id}/notifications?limit=20&cursor=XYZ`

Response: `200 OK`
```json
{
  "notifications": [
    {
      "id": "notif-987654321",
      "type": "new_message",
      "title": "You received a new message",
      "body": "Hey, are we still meeting today?",
      "read": false,
      "created_at": "2026-04-30T10:00:00Z"
    }
  ],
  "next_cursor": "ABC"
}
```

### 3.3 Mark Notification as Read
Endpoint: `POST /v1/users/{user_id}/notifications/{notification_id}:read`

Response:
```json
{ "status": "OK" }
```

## 4. Data Model

Because the system writes ~100M notifications/day and needs low-latency writes + fast sequential reads per user, a NoSQL store (Cassandra/DynamoDB) is a good fit for in-app notifications. Redis is used for hot-path lookups (preferences, idempotency, rate limits).

### 4.1 Table: `notifications` (Cassandra/DynamoDB)

Fields:

| Field | Type | Description | Indexing |
|---|---|---|---|
| user_id | UUID/String | Recipient user | Partition key |
| created_at | Timestamp | Created time | Clustering/sort key (DESC) |
| notification_id | UUID/String | Unique row id | (optional) |
| type | String | Event/notification type | (optional) |
| title | String | Title | |
| body | String | Body | |
| read_at / read | Timestamp/Bool | Read state | (optional) |
| expires_at | Timestamp | TTL/expiry | TTL |

Primary access pattern:
- `Get latest notifications for user` by `(user_id, created_at DESC)`.

### 4.2 Cache: `prefs:{user_id}` (Redis)

Example:
```json
{
  "email_enabled": true,
  "push_enabled": false,
  "quiet_hours_start": "22:00",
  "quiet_hours_end": "08:00",
  "device_tokens": ["token123..."],
  "email": "user@example.com"
}
```

### 4.3 Idempotency (Redis)

- Key: `idemp:{idempotency_key}`
- Operation: `SETNX` + TTL (e.g., 24 hours or longer depending on event type)

This prevents duplicate deliveries when upstream producers retry or when consumers are at-least-once.

## 5. Scaling Strategy

### Horizontal scaling
- API Gateway / Notification Service: stateless, scale-out behind load balancer.
- Workers: scale by queue depth / consumer lag.

### Queue / bus scaling
- Kafka topics partitioned by `user_id` (keeps per-user ordering) or by a consistent hash of `(user_id, type)`.
- Queue absorbs spikes; latency may increase temporarily but the system remains available.

### Database scaling
- Cassandra/DynamoDB partitions naturally by `user_id` and scales by adding nodes/throughput.

### Caching
- Redis Cluster shards preference objects and rate-limit counters.
- Goal: very high cache hit rate (e.g., >99%) on the hot path.

## 6. Reliability & Failures

### Retries & DLQ
- Transient errors (timeouts, 5xx from providers) → retry with exponential backoff + jitter.
- After max attempts (e.g., 5) → Dead Letter Queue for audit/replay.

### Deduplication
- At-least-once processing is assumed (common for Kafka/RabbitMQ consumers).
- Idempotency key stored in Redis (SETNX) prevents double send.

### Rate limiting
- Implemented via Redis token bucket or sliding window.
- Example policy: max 5 push notifications per user per hour (configurable).

## 7. Tradeoffs

1) **Push vs Pull for in-app**
- Push via WebSocket/SSE gives low-latency updates but requires a socket cluster and more memory.
- Pull (polling) is simpler but increases latency and server load.

2) **Consistency vs Latency/Availability**
- We prefer availability and low latency: accept eventual consistency.
- A preference update may take seconds to propagate to cache; a notification could “slip through” rarely.

3) **Synchronous vs Asynchronous delivery**
- Asynchronous (202 Accepted + queue) decouples upstream services from provider latency/outages.
- The tradeoff is that upstream services don’t get an immediate “delivered” result.

---

Done by: <YOUR NAME HERE>
