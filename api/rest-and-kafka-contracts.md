# REST API & Kafka Event Contracts

This document specifies the synchronous REST API contracts, canonical error payload format, asynchronous Kafka `EventEnvelope` schemas, and the X12 834 (005010X220A1) to JSON adapter mapping for the Healthcare Member ID Card Platform.

---

## 1. Global REST API Conventions

### 1.1 Service Base URLs (Local Native Runtime)

| Service | Port | Base Path |
|---|---|---|
| API Gateway (Edge) | `8080` | `http://localhost:8080/api/v1` |
| Ingestion Service | `8081` | `http://localhost:8081/api/v1/ingestions` |
| Membership Service | `8082` | `http://localhost:8082/api/v1/members` |
| Provider Service | `8083` | `http://localhost:8083/api/v1/providers` |
| Plan & Benefits Service | `8084` | `http://localhost:8084/api/v1/plans` |
| Orchestrator Service | `8085` | `http://localhost:8085/api/v1/cards` |
| Generation Service | `8086` | `http://localhost:8086/api/v1/generation` |
| Document Service | `8087` | `http://localhost:8087/api/v1/documents` |
| Notification Service | `8088` | `http://localhost:8088/api/v1/notifications` |

### 1.2 Standard HTTP Headers

| Header | Required | Description |
|---|---|---|
| `Authorization` | Yes (external) | `Bearer <JWT>` issued by identity provider |
| `Content-Type` | Yes (body) | `application/json` (or `multipart/form-data` for file uploads) |
| `X-Correlation-Id` | Recommended | UUID v4 propagated across REST calls and Kafka `EventEnvelope.correlationId` |
| `X-Idempotency-Key` | Yes (`POST`/`PUT` mutations) | Client-generated key preventing duplicate side effects on retry |
| `Accept` | Optional | `application/json` (or `application/pdf`, `image/png` for document downloads) |

### 1.3 Standard Pagination Envelope

```json
{
  "content": [],
  "page": {
    "number": 0,
    "size": 20,
    "totalElements": 142,
    "totalPages": 8,
    "hasNext": true,
    "hasPrevious": false
  }
}
```

---

## 2. Standard Error Format (RFC 9457 Problem Details)

All services return `application/problem+json` for `4xx` and `5xx` responses using a unified error structure.

### 2.1 Schema

| Field | Type | Description |
|---|---|---|
| `type` | `string (URI)` | Stable URN/URL identifying the error category |
| `title` | `string` | Short, human-readable summary of the problem type |
| `status` | `integer` | HTTP status code |
| `detail` | `string` | Specific explanation for this occurrence (no PHI/PII leakage) |
| `instance` | `string (URI)` | Request path that triggered the error |
| `errorCode` | `string` | Machine-readable domain error code (e.g., `VALIDATION_FAILED`) |
| `timestamp` | `string (ISO-8601)` | UTC timestamp |
| `correlationId` | `string (UUID)` | Trace correlation ID matching `X-Correlation-Id` |
| `service` | `string` | Originating microservice name |
| `violations` | `array<object>` | Optional list of field/segment validation errors (`field`, `code`, `message`, `rejectedValue`) |

### 2.2 Concrete Error Examples

#### `400 Bad Request` — Field Validation Error

```json
{
  "type": "urn:hc:problem:validation-failed",
  "title": "Request Validation Failed",
  "status": 400,
  "detail": "One or more request fields failed schema validation.",
  "instance": "/api/v1/cards/issue",
  "errorCode": "HC_VAL_400",
  "timestamp": "2026-12-01T11:30:00.124Z",
  "correlationId": "9c6d4d6e-2f7b-4f88-9c10-4b887a0e2f11",
  "service": "orchestrator-service",
  "violations": [
    {
      "field": "reasonCode",
      "code": "INVALID_ENUM",
      "message": "Must be one of: NEW_ENROLLMENT, PLAN_CHANGE, PCP_CHANGE, LOST_CARD, RENEWAL, DEMOGRAPHIC_UPDATE",
      "rejectedValue": "DAMAGED"
    },
    {
      "field": "subscriberId",
      "code": "NOT_BLANK",
      "message": "subscriberId must be a valid UUID",
      "rejectedValue": null
    }
  ]
}
```

#### `409 Conflict` — Duplicate Idempotency / Checksum

```json
{
  "type": "urn:hc:problem:duplicate-resource",
  "title": "Duplicate Batch File Detected",
  "status": 409,
  "detail": "An ingestion batch with SHA-256 checksum 'e3b0c442...' has already been processed.",
  "instance": "/api/v1/ingestions/x12-834",
  "errorCode": "HC_ING_409_DUPLICATE_FILE",
  "timestamp": "2026-12-01T11:31:12.008Z",
  "correlationId": "44c8e1a2-6f93-4e05-b664-c1c88991a002",
  "service": "ingestion-service",
  "existingBatchId": "b8c1f2d0-7a91-4d30-9f55-1287aa09c310"
}
```

#### `422 Unprocessable Entity` — Domain Rule Failure

```json
{
  "type": "urn:hc:problem:domain-rule-violation",
  "title": "Enrollment Not Eligible for Card Issuance",
  "status": 422,
  "detail": "Member enrollment '7a19d3e4-...' is in TERMED status and cannot trigger a new ID card.",
  "instance": "/api/v1/cards/issue",
  "errorCode": "HC_ORC_422_INELIGIBLE_ENROLLMENT",
  "timestamp": "2026-12-01T11:32:04.519Z",
  "correlationId": "238f9f1a-4119-4c5c-88c9-41002348a112",
  "service": "orchestrator-service"
}
```

#### `503 Service Unavailable` — Downstream Dependency Outage

```json
{
  "type": "urn:hc:problem:dependency-unavailable",
  "title": "Downstream Service Unavailable",
  "status": 503,
  "detail": "plan-service circuit breaker is OPEN; unable to enrich plan benefits.",
  "instance": "/api/v1/cards/issue",
  "errorCode": "HC_ORC_503_PLAN_SERVICE_DOWN",
  "timestamp": "2026-12-01T11:33:45.901Z",
  "correlationId": "7d10b220-1e4a-4f38-8d2c-80b918c44d31",
  "service": "orchestrator-service",
  "retryAfterSeconds": 30
}
```

---

## 3. Service REST API Contracts

### 3.1 Ingestion Service (`8081`)

#### `POST /api/v1/ingestions/x12-834`
Uploads a raw X12 834 EDI file (`multipart/form-data` with parts `file` and `metadata`).

**`metadata` JSON Part:**
```json
{
  "sourceSystem": "EMPLOYER_PORTAL_SFTP",
  "fileName": "acme_834_20261201.edi",
  "triggerCardIssuance": true
}
```

**Response (`202 Accepted`):**
```json
{
  "batchId": "b8c1f2d0-7a91-4d30-9f55-1287aa09c310",
  "sourceSystem": "EMPLOYER_PORTAL_SFTP",
  "sourceType": "X12_834",
  "fileName": "acme_834_20261201.edi",
  "fileChecksumSha256": "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
  "status": "RECEIVED",
  "receivedAt": "2026-12-01T11:35:00.000Z"
}
```

#### `POST /api/v1/ingestions/members/batch`
Ingests normalized JSON enrollment records directly (e.g., from real-time eligibility portals).

**Request:**
```json
{
  "sourceSystem": "CRM_ELIGIBILITY_SYNC",
  "batchReference": "CRM-20261201-004",
  "records": [
    {
      "externalMemberRef": "EXT-SUB-990123",
      "maintenanceTypeCode": "021",
      "subscriber": {
        "externalSubscriberId": "SUB-990123",
        "ssnLast4": "6789",
        "firstName": "Elena",
        "middleName": "M",
        "lastName": "Rostova",
        "dateOfBirth": "1988-04-19",
        "genderCode": "F",
        "email": "elena.rostova@example.com",
        "phoneNumber": "+13125550192",
        "preferredLanguage": "en-US",
        "address": {
          "line1": "450 N Michigan Ave",
          "line2": "Apt 12B",
          "city": "Chicago",
          "stateCode": "IL",
          "postalCode": "60611",
          "countryCode": "US"
        }
      },
      "dependents": [
        {
          "externalDependentId": "DEP-990123-01",
          "relationshipCode": "SPOUSE",
          "firstName": "Marcus",
          "lastName": "Rostov",
          "dateOfBirth": "1986-09-03",
          "genderCode": "M"
        }
      ],
      "enrollment": {
        "planCode": "PPO-GOLD-2026",
        "groupNumber": "GRP-ACME-100",
        "subgroupNumber": "SUB-IL-01",
        "coverageTier": "EMPLOYEE_SPOUSE",
        "pcpNpi": "1234567893",
        "effectiveDate": "2027-01-01",
        "terminationDate": null
      }
    }
  ]
}
```

**Response (`202 Accepted`):**
```json
{
  "batchId": "5e210772-9142-485a-b73e-8d8ef7aa014c",
  "status": "VALIDATED",
  "totalRecords": 1,
  "processedRecords": 1,
  "failedRecords": 0,
  "receivedAt": "2026-12-01T11:36:10.420Z"
}
```

#### `GET /api/v1/ingestions/batches/{batchId}`

**Response (`200 OK`):**
```json
{
  "batchId": "5e210772-9142-485a-b73e-8d8ef7aa014c",
  "sourceSystem": "CRM_ELIGIBILITY_SYNC",
  "sourceType": "JSON_API",
  "fileName": "CRM-20261201-004.json",
  "status": "COMPLETED",
  "totalRecords": 1,
  "processedRecords": 1,
  "failedRecords": 0,
  "validationErrors": [],
  "receivedAt": "2026-12-01T11:36:10.420Z",
  "completedAt": "2026-12-01T11:36:11.095Z"
}
```

---

### 3.2 Membership Service (`8082`)

#### `GET /api/v1/members/{subscriberId}`

**Response (`200 OK`):**
```json
{
  "subscriberId": "1a4d7c20-8e33-4a8e-9b1f-541f0099cc01",
  "memberUid": "HC-88401922",
  "externalSubscriberId": "SUB-990123",
  "firstName": "Elena",
  "middleName": "M",
  "lastName": "Rostova",
  "dateOfBirth": "1988-04-19",
  "genderCode": "F",
  "email": "elena.rostova@example.com",
  "phoneNumber": "+13125550192",
  "preferredLanguage": "en-US",
  "address": {
    "line1": "450 N Michigan Ave",
    "line2": "Apt 12B",
    "city": "Chicago",
    "stateCode": "IL",
    "postalCode": "60611",
    "countryCode": "US"
  },
  "status": "ACTIVE",
  "dependents": [
    {
      "dependentId": "6c0a11b2-39d7-4f88-9021-8119cc881102",
      "memberUid": "HC-88401923",
      "relationshipCode": "SPOUSE",
      "firstName": "Marcus",
      "lastName": "Rostov",
      "dateOfBirth": "1986-09-03",
      "status": "ACTIVE"
    }
  ],
  "activeEnrollments": [
    {
      "enrollmentId": "7a19d3e4-51ab-4d02-a319-70a01122bb33",
      "planCode": "PPO-GOLD-2026",
      "groupNumber": "GRP-ACME-100",
      "subgroupNumber": "SUB-IL-01",
      "coverageTier": "EMPLOYEE_SPOUSE",
      "pcpNpi": "1234567893",
      "effectiveDate": "2027-01-01",
      "terminationDate": null,
      "enrollmentStatus": "ACTIVE"
    }
  ],
  "cardPreferences": {
    "deliveryChannel": "BOTH",
    "paperlessConsent": true,
    "preferredEmail": "elena.rostova@example.com",
    "preferredPhone": "+13125550192"
  }
}
```

#### `PUT /api/v1/members/{subscriberId}/preferences`

**Request:**
```json
{
  "deliveryChannel": "DIGITAL_ONLY",
  "paperlessConsent": true,
  "preferredEmail": "elena.rostova@example.com",
  "preferredPhone": "+13125550192"
}
```

**Response (`200 OK`):**
```json
{
  "preferenceId": "0f8b22e1-18cc-4c22-910a-556677889900",
  "subscriberId": "1a4d7c20-8e33-4a8e-9b1f-541f0099cc01",
  "deliveryChannel": "DIGITAL_ONLY",
  "paperlessConsent": true,
  "consentTimestamp": "2026-12-01T11:40:00.000Z",
  "preferredEmail": "elena.rostova@example.com",
  "preferredPhone": "+13125550192"
}
```

---

### 3.3 Provider Service (`8083`)

#### `GET /api/v1/providers/npi/{npi}?networkCode=NET-PPO-NAT`

**Response (`200 OK`):**
```json
{
  "providerId": "c11b4a88-0923-411f-a2b1-009988776655",
  "npi": "1234567893",
  "firstName": "Arjun",
  "lastName": "Mehta",
  "credentials": "MD",
  "displayName": "Arjun Mehta, MD",
  "organizationName": "Lakeshore Primary Care Associates",
  "providerType": "INDIVIDUAL",
  "specialtyCode": "207Q00000X",
  "specialtyName": "Family Medicine",
  "status": "ACTIVE",
  "primaryLocation": {
    "locationId": "d22c5b99-1122-4333-8444-555666777888",
    "locationName": "Lakeshore Medical Pavilion",
    "addressLine1": "200 E Randolph St",
    "city": "Chicago",
    "stateCode": "IL",
    "postalCode": "60601",
    "phoneNumber": "+13125550140"
  },
  "networkAffiliation": {
    "networkCode": "NET-PPO-NAT",
    "networkName": "National Choice PPO",
    "networkType": "PPO",
    "pcpEligible": true,
    "tierCode": "TIER_1",
    "status": "ACTIVE"
  }
}
```

---

### 3.4 Plan & Benefits Service (`8084`)

#### `GET /api/v1/plans/{planCode}?groupNumber=GRP-ACME-100`

**Response (`200 OK`):**
```json
{
  "planId": "e33d6c11-2233-4444-9555-666777888999",
  "planCode": "PPO-GOLD-2026",
  "planName": "Gold Choice PPO 2026",
  "marketingName": "HealthCare Gold Choice PPO",
  "productLine": "COMMERCIAL",
  "planType": "PPO",
  "networkCode": "NET-PPO-NAT",
  "planYear": 2026,
  "pharmacyRouting": {
    "rxBin": "004336",
    "rxPcn": "ADV",
    "rxGroup": "RXACME100"
  },
  "payerIdEdi": "HC88001",
  "contacts": {
    "customerServicePhone": "1-800-555-0100",
    "nurseLinePhone": "1-800-555-0199",
    "providerServicePhone": "1-800-555-0150",
    "claimsMailingAddress": "PO Box 90400, Chicago, IL 60690"
  },
  "groupAssignment": {
    "groupNumber": "GRP-ACME-100",
    "groupName": "Acme Health Systems Inc.",
    "subgroupNumber": "SUB-IL-01",
    "cardTemplateCode": "TPL-COMMERCIAL-PPO-V2",
    "brandingLogoKey": "logos/acme-health.svg"
  },
  "cardCostShares": [
    { "benefitCategory": "PCP_VISIT", "displayLabel": "PCP Copay", "copayAmount": 25.00, "displayOrder": 1 },
    { "benefitCategory": "SPECIALIST_VISIT", "displayLabel": "Specialist", "copayAmount": 45.00, "displayOrder": 2 },
    { "benefitCategory": "URGENT_CARE", "displayLabel": "Urgent Care", "copayAmount": 50.00, "displayOrder": 3 },
    { "benefitCategory": "ER_VISIT", "displayLabel": "Emergency Room", "copayAmount": 250.00, "displayOrder": 4 },
    { "benefitCategory": "RX_GENERIC", "displayLabel": "Rx Generic", "copayAmount": 10.00, "displayOrder": 5 },
    { "benefitCategory": "DEDUCTIBLE_IND", "displayLabel": "Ind Deductible", "deductibleAmount": 1000.00, "displayOrder": 6 }
  ]
}
```

---

### 3.5 Orchestrator Service (`8085`)

#### `POST /api/v1/cards/issue`
Initiates an asynchronous ID card issuance workflow (member portal reissue, admin trigger, or manual regeneration).

**Request:**
```json
{
  "subscriberId": "1a4d7c20-8e33-4a8e-9b1f-541f0099cc01",
  "enrollmentId": "7a19d3e4-51ab-4d02-a319-70a01122bb33",
  "triggerSource": "MEMBER_PORTAL",
  "reasonCode": "LOST_CARD",
  "requestedFormats": ["PDF_AND_PNG"],
  "deliveryChannelOverride": null
}
```

**Response (`202 Accepted`):**
```json
{
  "workflowId": "f44e7d22-3344-4555-a666-777888999000",
  "idempotencyKey": "MEMBER_PORTAL:1a4d7c20-8e33-4a8e-9b1f-541f0099cc01:LOST_CARD:20261201",
  "correlationId": "9c6d4d6e-2f7b-4f88-9c10-4b887a0e2f11",
  "currentState": "INITIATED",
  "initiatedAt": "2026-12-01T11:45:00.100Z",
  "statusUrl": "/api/v1/cards/workflows/f44e7d22-3344-4555-a666-777888999000"
}
```

#### `GET /api/v1/cards/workflows/{workflowId}`

**Response (`200 OK`):**
```json
{
  "workflowId": "f44e7d22-3344-4555-a666-777888999000",
  "subscriberId": "1a4d7c20-8e33-4a8e-9b1f-541f0099cc01",
  "memberUid": "HC-88401922",
  "planCode": "PPO-GOLD-2026",
  "groupNumber": "GRP-ACME-100",
  "reasonCode": "LOST_CARD",
  "currentState": "COMPLETED",
  "documentId": "a77b8c33-4455-4666-b777-888999000111",
  "initiatedAt": "2026-12-01T11:45:00.100Z",
  "completedAt": "2026-12-01T11:45:04.820Z",
  "steps": [
    { "stepName": "ENRICH_MEMBER_PLAN_PROVIDER", "fromState": "INITIATED", "toState": "DATA_READY", "stepStatus": "SUCCEEDED", "durationMs": 145 },
    { "stepName": "REQUEST_CARD_GENERATION", "fromState": "DATA_READY", "toState": "GENERATION_REQUESTED", "stepStatus": "SUCCEEDED", "durationMs": 32 },
    { "stepName": "RECORD_DOCUMENT_STORED", "fromState": "GENERATION_REQUESTED", "toState": "DOCUMENT_STORED", "stepStatus": "SUCCEEDED", "durationMs": 1820 },
    { "stepName": "DISPATCH_NOTIFICATION", "fromState": "DOCUMENT_STORED", "toState": "NOTIFICATION_REQUESTED", "stepStatus": "SUCCEEDED", "durationMs": 41 },
    { "stepName": "CONFIRM_DELIVERY", "fromState": "NOTIFICATION_REQUESTED", "toState": "COMPLETED", "stepStatus": "SUCCEEDED", "durationMs": 2682 }
  ]
}
```

---

### 3.6 Generation Service (`8086`)

#### `POST /api/v1/generation/jobs`
Creates a rendering job (primarily invoked via Kafka command, exposed over REST for operational replay/testing).

**Request:**
```json
{
  "workflowId": "f44e7d22-3344-4555-a666-777888999000",
  "templateCode": "TPL-COMMERCIAL-PPO-V2",
  "renderFormat": "PDF_AND_PNG",
  "cardData": {
    "memberUid": "HC-88401922",
    "subscriberId": "1a4d7c20-8e33-4a8e-9b1f-541f0099cc01",
    "memberFullName": "ELENA M ROSTOVA",
    "dependentsOnCard": ["MARCUS ROSTOV"],
    "groupNumber": "GRP-ACME-100",
    "planMarketingName": "HealthCare Gold Choice PPO",
    "planType": "PPO",
    "effectiveDate": "2027-01-01",
    "rxBin": "004336",
    "rxPcn": "ADV",
    "rxGroup": "RXACME100",
    "payerIdEdi": "HC88001",
    "pcpName": "ARJUN MEHTA, MD",
    "pcpPhone": "312-555-0140",
    "costShares": [
      { "label": "PCP Copay", "value": "$25" },
      { "label": "Specialist", "value": "$45" },
      { "label": "Urgent Care", "value": "$50" },
      { "label": "Emergency Room", "value": "$250" }
    ]
  }
}
```

**Response (`201 Created`):**
```json
{
  "jobId": "8899aa11-2233-4455-8667-778899aabbcc",
  "workflowId": "f44e7d22-3344-4555-a666-777888999000",
  "cardNumber": "HC88401922-2026-01",
  "status": "QUEUED",
  "queuedAt": "2026-12-01T11:45:00.290Z"
}
```

---

### 3.7 Document Service (`8087`)

#### `GET /api/v1/documents/{documentId}`

**Response (`200 OK`):**
```json
{
  "documentId": "a77b8c33-4455-4666-b777-888999000111",
  "documentUid": "DOC-20261201-000841",
  "workflowId": "f44e7d22-3344-4555-a666-777888999000",
  "subscriberId": "1a4d7c20-8e33-4a8e-9b1f-541f0099cc01",
  "memberUid": "HC-88401922",
  "documentType": "ID_CARD_PDF",
  "fileName": "HC-88401922-id-card-v1.pdf",
  "mimeType": "application/pdf",
  "fileSizeBytes": 184320,
  "sha256Checksum": "3a7bd3e2360a3d29eea436fcfb7e44c735d117c42d1c1835420b6b9942dd4f1b",
  "versionNo": 1,
  "isLatest": true,
  "status": "ACTIVE",
  "downloadUrl": "http://localhost:8087/api/v1/documents/a77b8c33-4455-4666-b777-888999000111/download",
  "expiresAt": "2033-12-01T00:00:00.000Z",
  "createdAt": "2026-12-01T11:45:02.110Z"
}
```

---

### 3.8 Notification Service (`8088`)

#### `POST /api/v1/notifications/dispatch`

**Request:**
```json
{
  "workflowId": "f44e7d22-3344-4555-a666-777888999000",
  "subscriberId": "1a4d7c20-8e33-4a8e-9b1f-541f0099cc01",
  "memberUid": "HC-88401922",
  "documentId": "a77b8c33-4455-4666-b777-888999000111",
  "templateCode": "ID_CARD_READY",
  "channel": "EMAIL",
  "locale": "en-US",
  "recipientAddress": "elena.rostova@example.com",
  "variables": {
    "firstName": "Elena",
    "planMarketingName": "HealthCare Gold Choice PPO",
    "portalCardUrl": "http://localhost:8080/portal/cards/a77b8c33-4455-4666-b777-888999000111"
  }
}
```

**Response (`202 Accepted`):**
```json
{
  "notificationId": "9900bb22-4455-4666-8777-112233445566",
  "workflowId": "f44e7d22-3344-4555-a666-777888999000",
  "channel": "EMAIL",
  "status": "PENDING",
  "createdAt": "2026-12-01T11:45:02.300Z"
}
```

---

## 4. Kafka Event Architecture & `EventEnvelope` Schemas

### 4.1 Topic Catalog

| Topic Name | Producer | Consumers | Partition Key | Partitions | Retention |
|---|---|---|---|---|---|
| `hc.ingestion.member-parsed.v1` | Ingestion | Membership | `externalMemberRef` | 6 | 7 days |
| `hc.ingestion.batch-completed.v1` | Ingestion | Monitoring / Reporting | `batchId` | 3 | 14 days |
| `hc.membership.enrollment-changed.v1` | Membership | Orchestrator | `subscriberId` | 6 | 14 days |
| `hc.orchestrator.card-generation-requested.v1` | Orchestrator | Generation | `workflowId` | 6 | 7 days |
| `hc.generation.card-rendered.v1` | Generation | Orchestrator | `workflowId` | 6 | 7 days |
| `hc.document.stored.v1` | Document | Orchestrator, Audit | `subscriberId` | 6 | 30 days |
| `hc.orchestrator.notification-requested.v1` | Orchestrator | Notification | `subscriberId` | 6 | 7 days |
| `hc.notification.delivery-status.v1` | Notification | Orchestrator | `workflowId` | 6 | 14 days |
| `hc.platform.dead-letter.v1` | Any consumer (DLQ) | Ops / Replay Tooling | `originalTopic` | 3 | 30 days |

### 4.2 Canonical `EventEnvelope<T>` JSON Schema

Every Kafka record value serializes to UTF-8 JSON conforming to `EventEnvelope<T>`:

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "urn:hc:schema:event-envelope:v1",
  "title": "EventEnvelope",
  "type": "object",
  "required": [
    "eventId",
    "eventType",
    "eventVersion",
    "sourceService",
    "occurredAt",
    "correlationId",
    "idempotencyKey",
    "partitionKey",
    "payload"
  ],
  "properties": {
    "eventId": { "type": "string", "format": "uuid" },
    "eventType": { "type": "string", "example": "MemberEnrollmentChangedEvent" },
    "eventVersion": { "type": "string", "pattern": "^v[0-9]+$" },
    "sourceService": { "type": "string" },
    "occurredAt": { "type": "string", "format": "date-time" },
    "correlationId": { "type": "string", "format": "uuid" },
    "causationId": { "type": ["string", "null"], "format": "uuid" },
    "idempotencyKey": { "type": "string" },
    "traceParent": { "type": ["string", "null"] },
    "partitionKey": { "type": "string" },
    "metadata": {
      "type": "object",
      "additionalProperties": { "type": "string" }
    },
    "payload": { "type": "object" }
  }
}
```

### 4.3 Domain Event Examples

#### 1. `hc.ingestion.member-parsed.v1` (`MemberEnrollmentParsedEvent`)
```json
{
  "eventId": "019381a0-1000-7000-8000-000000000001",
  "eventType": "MemberEnrollmentParsedEvent",
  "eventVersion": "v1",
  "sourceService": "ingestion-service",
  "occurredAt": "2026-12-01T11:35:01.120Z",
  "correlationId": "44c8e1a2-6f93-4e05-b664-c1c88991a002",
  "causationId": null,
  "idempotencyKey": "ING:b8c1f2d0-7a91-4d30-9f55-1287aa09c310:1",
  "traceParent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
  "partitionKey": "SUB-990123",
  "metadata": {
    "batchId": "b8c1f2d0-7a91-4d30-9f55-1287aa09c310",
    "sourceType": "X12_834"
  },
  "payload": {
    "batchId": "b8c1f2d0-7a91-4d30-9f55-1287aa09c310",
    "recordId": "3b99f001-1234-4abc-9def-001122334455",
    "maintenanceTypeCode": "021",
    "subscriber": {
      "externalSubscriberId": "SUB-990123",
      "ssnLast4": "6789",
      "firstName": "Elena",
      "middleName": "M",
      "lastName": "Rostova",
      "dateOfBirth": "1988-04-19",
      "genderCode": "F",
      "email": "elena.rostova@example.com",
      "phoneNumber": "+13125550192",
      "address": {
        "line1": "450 N Michigan Ave",
        "line2": "Apt 12B",
        "city": "Chicago",
        "stateCode": "IL",
        "postalCode": "60611",
        "countryCode": "US"
      }
    },
    "dependents": [
      {
        "externalDependentId": "DEP-990123-01",
        "relationshipCode": "SPOUSE",
        "firstName": "Marcus",
        "lastName": "Rostov",
        "dateOfBirth": "1986-09-03",
        "genderCode": "M"
      }
    ],
    "enrollment": {
      "planCode": "PPO-GOLD-2026",
      "groupNumber": "GRP-ACME-100",
      "subgroupNumber": "SUB-IL-01",
      "coverageTier": "EMPLOYEE_SPOUSE",
      "pcpNpi": "1234567893",
      "effectiveDate": "2027-01-01",
      "terminationDate": null
    }
  }
}
```

#### 2. `hc.membership.enrollment-changed.v1` (`MemberEnrollmentChangedEvent`)
```json
{
  "eventId": "019381a0-2000-7000-8000-000000000002",
  "eventType": "MemberEnrollmentChangedEvent",
  "eventVersion": "v1",
  "sourceService": "membership-service",
  "occurredAt": "2026-12-01T11:35:01.480Z",
  "correlationId": "44c8e1a2-6f93-4e05-b664-c1c88991a002",
  "causationId": "019381a0-1000-7000-8000-000000000001",
  "idempotencyKey": "MEM:7a19d3e4-51ab-4d02-a319-70a01122bb33:021:2027-01-01",
  "traceParent": "00-4bf92f3577b34da6a3ce929d0e0e4736-11a067aa0ba902b8-01",
  "partitionKey": "1a4d7c20-8e33-4a8e-9b1f-541f0099cc01",
  "metadata": {
    "reasonCode": "NEW_ENROLLMENT"
  },
  "payload": {
    "subscriberId": "1a4d7c20-8e33-4a8e-9b1f-541f0099cc01",
    "memberUid": "HC-88401922",
    "enrollmentId": "7a19d3e4-51ab-4d02-a319-70a01122bb33",
    "planCode": "PPO-GOLD-2026",
    "groupNumber": "GRP-ACME-100",
    "subgroupNumber": "SUB-IL-01",
    "pcpNpi": "1234567893",
    "effectiveDate": "2027-01-01",
    "maintenanceTypeCode": "021",
    "reasonCode": "NEW_ENROLLMENT",
    "cardTriggerEligible": true,
    "deliveryChannel": "BOTH"
  }
}
```

#### 3. `hc.orchestrator.card-generation-requested.v1` (`CardGenerationRequestedEvent`)
```json
{
  "eventId": "019381a0-3000-7000-8000-000000000003",
  "eventType": "CardGenerationRequestedEvent",
  "eventVersion": "v1",
  "sourceService": "orchestrator-service",
  "occurredAt": "2026-12-01T11:35:01.790Z",
  "correlationId": "44c8e1a2-6f93-4e05-b664-c1c88991a002",
  "causationId": "019381a0-2000-7000-8000-000000000002",
  "idempotencyKey": "ORC:GEN:f44e7d22-3344-4555-a666-777888999000",
  "traceParent": "00-4bf92f3577b34da6a3ce929d0e0e4736-22b067aa0ba902b9-01",
  "partitionKey": "f44e7d22-3344-4555-a666-777888999000",
  "metadata": {
    "triggerSource": "ENROLLMENT_EVENT"
  },
  "payload": {
    "workflowId": "f44e7d22-3344-4555-a666-777888999000",
    "subscriberId": "1a4d7c20-8e33-4a8e-9b1f-541f0099cc01",
    "memberUid": "HC-88401922",
    "templateCode": "TPL-COMMERCIAL-PPO-V2",
    "renderFormat": "PDF_AND_PNG",
    "cardSnapshot": {
      "memberFullName": "ELENA M ROSTOVA",
      "dependentsOnCard": ["MARCUS ROSTOV"],
      "groupNumber": "GRP-ACME-100",
      "groupName": "Acme Health Systems Inc.",
      "planMarketingName": "HealthCare Gold Choice PPO",
      "planType": "PPO",
      "effectiveDate": "2027-01-01",
      "rxBin": "004336",
      "rxPcn": "ADV",
      "rxGroup": "RXACME100",
      "payerIdEdi": "HC88001",
      "pcpName": "ARJUN MEHTA, MD",
      "pcpPhone": "312-555-0140",
      "customerServicePhone": "1-800-555-0100",
      "claimsMailingAddress": "PO Box 90400, Chicago, IL 60690",
      "costShares": [
        { "displayLabel": "PCP Copay", "displayValue": "$25" },
        { "displayLabel": "Specialist", "displayValue": "$45" },
        { "displayLabel": "Urgent Care", "displayValue": "$50" },
        { "displayLabel": "Emergency Room", "displayValue": "$250" }
      ]
    }
  }
}
```

#### 4. `hc.generation.card-rendered.v1` (`CardRenderedEvent`)
```json
{
  "eventId": "019381a0-4000-7000-8000-000000000004",
  "eventType": "CardRenderedEvent",
  "eventVersion": "v1",
  "sourceService": "generation-service",
  "occurredAt": "2026-12-01T11:35:03.610Z",
  "correlationId": "44c8e1a2-6f93-4e05-b664-c1c88991a002",
  "causationId": "019381a0-3000-7000-8000-000000000003",
  "idempotencyKey": "GEN:DONE:8899aa11-2233-4455-8667-778899aabbcc",
  "traceParent": null,
  "partitionKey": "f44e7d22-3344-4555-a666-777888999000",
  "metadata": {},
  "payload": {
    "workflowId": "f44e7d22-3344-4555-a666-777888999000",
    "jobId": "8899aa11-2233-4455-8667-778899aabbcc",
    "subscriberId": "1a4d7c20-8e33-4a8e-9b1f-541f0099cc01",
    "memberUid": "HC-88401922",
    "status": "COMPLETED",
    "renderDurationMs": 1820,
    "artifacts": [
      {
        "artifactType": "CARD_PDF",
        "documentId": "a77b8c33-4455-4666-b777-888999000111",
        "fileName": "HC-88401922-id-card-v1.pdf",
        "mimeType": "application/pdf",
        "sha256Checksum": "3a7bd3e2360a3d29eea436fcfb7e44c735d117c42d1c1835420b6b9942dd4f1b"
      },
      {
        "artifactType": "FRONT_PNG",
        "documentId": "b88c9d44-5566-4777-8888-999000111222",
        "fileName": "HC-88401922-front-v1.png",
        "mimeType": "image/png",
        "sha256Checksum": "91b4d142823f7d20c5f08df69122de43f35f057a988d9619f6d3138485c9a203"
      }
    ]
  }
}
```

#### 5. `hc.orchestrator.notification-requested.v1` (`NotificationRequestedEvent`)
```json
{
  "eventId": "019381a0-5000-7000-8000-000000000005",
  "eventType": "NotificationRequestedEvent",
  "eventVersion": "v1",
  "sourceService": "orchestrator-service",
  "occurredAt": "2026-12-01T11:35:03.660Z",
  "correlationId": "44c8e1a2-6f93-4e05-b664-c1c88991a002",
  "causationId": "019381a0-4000-7000-8000-000000000004",
  "idempotencyKey": "ORC:NOTIF:f44e7d22-3344-4555-a666-777888999000:EMAIL",
  "traceParent": null,
  "partitionKey": "1a4d7c20-8e33-4a8e-9b1f-541f0099cc01",
  "metadata": {},
  "payload": {
    "workflowId": "f44e7d22-3344-4555-a666-777888999000",
    "subscriberId": "1a4d7c20-8e33-4a8e-9b1f-541f0099cc01",
    "memberUid": "HC-88401922",
    "documentId": "a77b8c33-4455-4666-b777-888999000111",
    "channels": ["EMAIL", "PRINT_MAIL"],
    "templateCode": "ID_CARD_READY",
    "locale": "en-US",
    "recipientEmail": "elena.rostova@example.com",
    "variables": {
      "firstName": "Elena",
      "planMarketingName": "HealthCare Gold Choice PPO",
      "effectiveDate": "2027-01-01"
    }
  }
}
```

#### 6. `hc.notification.delivery-status.v1` (`NotificationDeliveryStatusEvent`)
```json
{
  "eventId": "019381a0-6000-7000-8000-000000000006",
  "eventType": "NotificationDeliveryStatusEvent",
  "eventVersion": "v1",
  "sourceService": "notification-service",
  "occurredAt": "2026-12-01T11:35:04.800Z",
  "correlationId": "44c8e1a2-6f93-4e05-b664-c1c88991a002",
  "causationId": "019381a0-5000-7000-8000-000000000005",
  "idempotencyKey": "NOTIF:STATUS:9900bb22-4455-4666-8777-112233445566:DELIVERED",
  "traceParent": null,
  "partitionKey": "f44e7d22-3344-4555-a666-777888999000",
  "metadata": {},
  "payload": {
    "notificationId": "9900bb22-4455-4666-8777-112233445566",
    "workflowId": "f44e7d22-3344-4555-a666-777888999000",
    "subscriberId": "1a4d7c20-8e33-4a8e-9b1f-541f0099cc01",
    "channel": "EMAIL",
    "status": "DELIVERED",
    "providerName": "SMTP_LOCAL",
    "providerMessageId": "<msg-20261201-9900bb22@localhost>",
    "deliveredAt": "2026-12-01T11:35:04.780Z"
  }
}
```

#### 7. `hc.platform.dead-letter.v1` (`DeadLetterEvent`)
```json
{
  "eventId": "019381a0-9999-7000-8000-000000000999",
  "eventType": "DeadLetterEvent",
  "eventVersion": "v1",
  "sourceService": "generation-service",
  "occurredAt": "2026-12-01T11:50:00.000Z",
  "correlationId": "44c8e1a2-6f93-4e05-b664-c1c88991a002",
  "causationId": "019381a0-3000-7000-8000-000000000003",
  "idempotencyKey": "DLQ:019381a0-3000-7000-8000-000000000003",
  "traceParent": null,
  "partitionKey": "hc.orchestrator.card-generation-requested.v1",
  "metadata": {
    "originalTopic": "hc.orchestrator.card-generation-requested.v1",
    "originalPartition": "2",
    "originalOffset": "10482"
  },
  "payload": {
    "consumerGroup": "generation-service-cg",
    "errorCode": "TEMPLATE_NOT_FOUND",
    "errorMessage": "Active template 'TPL-UNKNOWN' does not exist.",
    "retryAttemptsExhausted": 3,
    "failedAt": "2026-12-01T11:49:59.980Z",
    "rawMessage": "{...}"
  }
}
```

---

## 5. X12 834 (005010X220A1) to JSON Adapter Mapping

The Ingestion Service transforms inbound ANSI X12 834 Benefit Enrollment and Maintenance transactions (HIPAA 5010A1 `005010X220A1`) into normalized `MemberEnrollmentParsedEvent` JSON records.

### 5.1 Segment-by-Segment Mapping Specification

| X12 Segment / Element | Qualifier / Meaning | Target JSON Path (`payload.*`) | Transformation / Validation Rule |
|---|---|---|---|
| `ST*834*<ctrlNo>*005010X220A1` | Transaction Set Control Number | `transactionSetControlNo` | Must equal `SE02`; version must be `005010X220A1` |
| `N1*P5*<SponsorName>*FI*<TaxId>` | Plan Sponsor | `metadata.sponsorName`, `metadata.sponsorTaxId` | Optional enrichment verification |
| `INS*<Y/N>*<RelCode>*<MaintCode>` | Member Level Detail | Role + `maintenanceTypeCode` | `INS01=Y` = Subscriber, `INS01=N` = Dependent; `INS02=18` Self, `01` Spouse, `19` Child |
| `REF*0F*<SubId>` | Subscriber Identifier | `subscriber.externalSubscriberId` | Required for all members (`2000` loop) |
| `REF*1L*<GroupNum>` | Group or Policy Number | `enrollment.groupNumber` | Required; mapped to `hc_plan_db.employer_groups.group_number` |
| `REF*DX*<Subgroup>` | Department / Subgroup | `enrollment.subgroupNumber` | Optional; defaults to `DEFAULT` |
| `DTP*356*D8*<CCYYMMDD>` | Eligibility Begin Date | `enrollment.effectiveDate` | Parsed `yyyyMMdd` -> ISO-8601 `yyyy-MM-dd` |
| `DTP*357*D8*<CCYYMMDD>` | Eligibility End Date | `enrollment.terminationDate` | Nullable; must be `>= effectiveDate` |
| `NM1*IL*1*<Last>*<First>*<Mid>***34*<SSN>` | Insured Name & SSN | `subscriber.lastName`, `firstName`, `middleName`, `ssnLast4` | `NM108=34` hashes full SSN (`SHA-256`) and stores only last 4 digits |
| `PER*IP**TE*<Phone>*EM*<Email>` | Member Contact Info | `subscriber.phoneNumber`, `email` | Normalized to E.164 phone format |
| `N3*<Addr1>*<Addr2>` | Street Address | `subscriber.address.line1`, `line2` | `line1` required for `PHYSICAL_ONLY` or `BOTH` delivery |
| `N4*<City>*<State>*<Zip>*<Country>` | City / State / Postal | `subscriber.address.city`, `stateCode`, `postalCode`, `countryCode` | `countryCode` defaults to `US` if omitted |
| `DMG*D8*<CCYYMMDD>*<Gender>` | Demographics | `dateOfBirth`, `genderCode` | `M`->`M`, `F`->`F`, `U`->`U` |
| `HD*<MaintType>**HLT*<PlanCode>*<Tier>` | Health Coverage | `enrollment.planCode`, `enrollment.coverageTier` | `EMP`->`INDIVIDUAL`, `ESP`->`EMPLOYEE_SPOUSE`, `ECH`->`EMPLOYEE_CHILDREN`, `FAM`->`FAMILY` |
| `LX*<Seq>` + `NM1*P3*1*<L>*<F>***XX*<NPI>` | Primary Care Provider (`2310` loop) | `enrollment.pcpNpi` | `NM101=P3`, `NM108=XX` must be a valid 10-digit Luhn NPI |

### 5.2 Maintenance Type Code (`INS03` / `HD01`) Card Trigger Rules

| Code | Meaning | Card Trigger Eligible | Orchestrator `reasonCode` |
|---|---|---|---|
| `021` | Addition (New Enrollment) | `true` | `NEW_ENROLLMENT` |
| `001` | Change (Plan, PCP, or Demographics) | `true` (if plan, PCP, or name changed) | `PLAN_CHANGE` / `PCP_CHANGE` / `DEMOGRAPHIC_UPDATE` |
| `024` | Cancellation / Termination | `false` | Terminates active enrollment; no card issued |
| `030` | Audit / Compare (Re-sync) | `false` (unless no active card exists) | `RENEWAL` (if renewal flag set) |

### 5.3 Sample Input: Raw X12 834 EDI Payload

```edi
ISA*00*          *00*          *ZZ*ACMEEMPLOYER   *ZZ*HCPLATFORM     *261201*1130*^*00501*000000042*0*P*:~
GS*BE*ACMEEMPLOYER*HCPLATFORM*20261201*1130*42*X*005010X220A1~
ST*834*0001*005010X220A1~
BGN*00*BATCH2026120101*20261201*113000****2~
N1*P5*ACME HEALTH SYSTEMS INC*FI*361234567~
N1*IN*HEALTHCARE PLATFORM PAYER*FI*369988776~
INS*Y*18*021*20*A***FT~
REF*0F*SUB-990123~
REF*1L*GRP-ACME-100~
REF*DX*SUB-IL-01~
DTP*356*D8*20270101~
NM1*IL*1*ROSTOVA*ELENA*M***34*123456789~
PER*IP**TE*3125550192*EM*elena.rostova@example.com~
N3*450 N MICHIGAN AVE*APT 12B~
N4*CHICAGO*IL*60611*US~
DMG*D8*19880419*F~
HD*021**HLT*PPO-GOLD-2026*ESP~
DTP*348*D8*20270101~
LX*1~
NM1*P3*1*MEHTA*ARJUN****XX*1234567893~
INS*N*01*021*20*A~
REF*0F*SUB-990123~
REF*23*DEP-990123-01~
NM1*IL*1*ROSTOV*MARCUS~
DMG*D8*19860903*M~
HD*021**HLT*PPO-GOLD-2026*ESP~
DTP*348*D8*20270101~
SE*26*0001~
GE*1*42~
IEA*1*000000042~
```

### 5.4 Sample Output: Normalized Adapter JSON

The X12 834 adapter groups `INS*Y` (Subscriber) and subsequent `INS*N` (Dependent) loops sharing `REF*0F*SUB-990123` into one household enrollment record:

```json
{
  "externalMemberRef": "SUB-990123",
  "transactionSetControlNo": "0001",
  "maintenanceTypeCode": "021",
  "subscriber": {
    "externalSubscriberId": "SUB-990123",
    "ssnHash": "15e2b0d3c33891ebb0f1ef609ec419420c20e320ce94c65fbc8c3312448eb225",
    "ssnLast4": "6789",
    "firstName": "Elena",
    "middleName": "M",
    "lastName": "Rostova",
    "dateOfBirth": "1988-04-19",
    "genderCode": "F",
    "email": "elena.rostova@example.com",
    "phoneNumber": "+13125550192",
    "preferredLanguage": "en-US",
    "address": {
      "line1": "450 N Michigan Ave",
      "line2": "Apt 12B",
      "city": "Chicago",
      "stateCode": "IL",
      "postalCode": "60611",
      "countryCode": "US"
    }
  },
  "dependents": [
    {
      "externalDependentId": "DEP-990123-01",
      "relationshipCode": "SPOUSE",
      "firstName": "Marcus",
      "lastName": "Rostov",
      "dateOfBirth": "1986-09-03",
      "genderCode": "M"
    }
  ],
  "enrollment": {
    "planCode": "PPO-GOLD-2026",
    "groupNumber": "GRP-ACME-100",
    "subgroupNumber": "SUB-IL-01",
    "coverageTier": "EMPLOYEE_SPOUSE",
    "pcpNpi": "1234567893",
    "effectiveDate": "2027-01-01",
    "terminationDate": null
  }
}
```
