# Database Architecture, ER Diagrams & Flyway Schemas

This document defines the physical database design, Entity-Relationship (ER) diagrams, and Flyway `V1__init.sql` DDL scripts for all **8 MySQL 8.0+ databases** powering the Healthcare Member ID Card Platform.

## 1. Database-per-Service Architecture & Conventions

Each microservice owns a dedicated MySQL schema running on a shared or standalone MySQL 8.0 instance (native Windows binary installation). Cross-service references use **logical UUID/code identifiers** (never cross-database physical foreign keys) and state synchronization occurs via Kafka events backed by the **Transactional Outbox** pattern.

### Database Inventory

| # | Service | Database Name | Port (App) | Primary Responsibilities |
|---|---|---|---|---|
| 1 | Ingestion Service | `hc_ingestion_db` | `8081` | X12 834 / CSV / JSON batch ingestion, parsing, validation errors |
| 2 | Membership Service | `hc_membership_db` | `8082` | Subscribers, dependents, coverage enrollments, delivery preferences |
| 3 | Provider Service | `hc_provider_db` | `8083` | PCP directory, NPI registry, practice locations, network affiliations |
| 4 | Plan & Benefits Service | `hc_plan_db` | `8084` | Employer groups, benefit plans, Rx routing codes, ID card cost shares |
| 5 | Orchestrator Service | `hc_orchestrator_db` | `8085` | Card issuance saga state machine, idempotency, step audit logs |
| 6 | Generation Service | `hc_generation_db` | `8086` | Versioned card templates, render jobs, barcode/QR & artifact staging |
| 7 | Document Service | `hc_document_db` | `8087` | Document metadata catalog, retention policies, HIPAA access audit logs |
| 8 | Notification Service | `hc_notification_db` | `8088` | Multi-channel templates, dispatch tracking, delivery receipts, suppression |

### Global DDL Standards

- **Engine & Charset**: `ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci`
- **Primary Keys**: `CHAR(36)` UUIDs for business/aggregate entities; `BIGINT UNSIGNED AUTO_INCREMENT` for high-volume append-only logs, validation errors, and outbox tables.
- **Timestamps**: `DATETIME(6)` in UTC (`DEFAULT CURRENT_TIMESTAMP(6)`).
- **Transactional Outbox**: Services that publish domain events (`hc_ingestion_db`, `hc_membership_db`, `hc_orchestrator_db`, `hc_generation_db`, `hc_document_db`, `hc_notification_db`) include an `outbox_events` table for atomic DB commit + Kafka publishing.

### Logical Cross-Database Reference Map

```mermaid
flowchart LR
    ING["hc_ingestion_db<br/>ingestion_records"] -->|enrollment payload| MEM["hc_membership_db<br/>subscribers / member_enrollments"]
    MEM -->|subscriber_id, enrollment_id| ORC["hc_orchestrator_db<br/>card_workflows"]
    PRV["hc_provider_db<br/>providers (pcp_npi)"] -.->|enriched via REST/cache| ORC
    PLN["hc_plan_db<br/>benefit_plans (plan_code, group_number)"] -.->|enriched via REST/cache| ORC
    ORC -->|workflow_id| GEN["hc_generation_db<br/>generation_jobs"]
    GEN -->|document_id| DOC["hc_document_db<br/>documents"]
    ORC -->|workflow_id, document_id| NOTIF["hc_notification_db<br/>notifications"]
```

---

## 2. `hc_ingestion_db` (Ingestion Service)

### ER Diagram

```mermaid
erDiagram
    INGESTION_BATCHES ||--o{ INGESTION_RECORDS : contains
    INGESTION_BATCHES ||--o{ INGESTION_VALIDATION_ERRORS : logs
    INGESTION_RECORDS ||--o{ INGESTION_VALIDATION_ERRORS : produces

    INGESTION_BATCHES {
        char(36) batch_id PK
        varchar(64) source_system
        enum source_type
        varchar(255) file_name
        char(64) file_checksum_sha256 UK
        bigint file_size_bytes
        varchar(512) storage_uri
        enum status
        int total_records
        int processed_records
        int failed_records
        datetime(6) received_at
        datetime(6) completed_at
    }

    INGESTION_RECORDS {
        char(36) record_id PK
        char(36) batch_id FK
        int sequence_no
        char(36) correlation_id
        varchar(64) external_member_ref
        varchar(32) transaction_set_control_no
        varchar(8) maintenance_type_code
        json raw_payload
        json normalized_payload
        enum status
        datetime(6) processed_at
    }

    INGESTION_VALIDATION_ERRORS {
        bigint error_id PK
        char(36) batch_id FK
        char(36) record_id FK
        varchar(16) segment_id
        varchar(128) field_path
        varchar(64) error_code
        varchar(512) error_message
        enum severity
        datetime(6) created_at
    }

    OUTBOX_EVENTS {
        bigint id PK
        char(36) event_id UK
        varchar(64) aggregate_type
        varchar(64) aggregate_id
        varchar(128) event_type
        varchar(128) topic
        varchar(128) partition_key
        json payload
        enum status
        int retry_count
        datetime(6) created_at
        datetime(6) published_at
    }
```

### Flyway `V1__init.sql` (`hc_ingestion_db`)

```sql
-- Flyway V1__init.sql for hc_ingestion_db
-- Engine: MySQL 8.0+

CREATE TABLE ingestion_batches (
    batch_id              CHAR(36)     NOT NULL,
    source_system         VARCHAR(64)  NOT NULL,
    source_type           ENUM('X12_834', 'JSON_API', 'CSV_BATCH') NOT NULL,
    file_name             VARCHAR(255) NOT NULL,
    file_checksum_sha256  CHAR(64)     NOT NULL,
    file_size_bytes       BIGINT UNSIGNED NOT NULL DEFAULT 0,
    storage_uri           VARCHAR(512) NULL,
    status                ENUM('RECEIVED', 'PARSING', 'VALIDATED', 'PARTIAL_SUCCESS', 'COMPLETED', 'FAILED') NOT NULL DEFAULT 'RECEIVED',
    total_records         INT UNSIGNED NOT NULL DEFAULT 0,
    processed_records     INT UNSIGNED NOT NULL DEFAULT 0,
    failed_records        INT UNSIGNED NOT NULL DEFAULT 0,
    error_summary         VARCHAR(1000) NULL,
    received_at           DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    completed_at          DATETIME(6)  NULL,
    created_at            DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at            DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_ingestion_batches PRIMARY KEY (batch_id),
    CONSTRAINT uq_ingestion_batches_checksum UNIQUE (file_checksum_sha256),
    CONSTRAINT chk_ingestion_batches_counts CHECK (processed_records + failed_records <= total_records OR total_records = 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_ingestion_batches_status_received
    ON ingestion_batches (status, received_at DESC);
CREATE INDEX idx_ingestion_batches_source_system
    ON ingestion_batches (source_system, source_type);

CREATE TABLE ingestion_records (
    record_id                   CHAR(36)    NOT NULL,
    batch_id                    CHAR(36)    NOT NULL,
    sequence_no                 INT UNSIGNED NOT NULL,
    correlation_id              CHAR(36)    NOT NULL,
    external_member_ref         VARCHAR(64) NULL,
    transaction_set_control_no  VARCHAR(32) NULL,
    maintenance_type_code       VARCHAR(8)  NULL,
    raw_payload                 JSON        NOT NULL,
    normalized_payload          JSON        NULL,
    status                      ENUM('PENDING', 'VALIDATED', 'PUBLISHED', 'FAILED', 'SKIPPED') NOT NULL DEFAULT 'PENDING',
    processed_at                DATETIME(6) NULL,
    created_at                  DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at                  DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_ingestion_records PRIMARY KEY (record_id),
    CONSTRAINT uq_ingestion_records_batch_seq UNIQUE (batch_id, sequence_no),
    CONSTRAINT fk_ingestion_records_batch FOREIGN KEY (batch_id)
        REFERENCES ingestion_batches (batch_id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_ingestion_records_status
    ON ingestion_records (batch_id, status);
CREATE INDEX idx_ingestion_records_ext_ref
    ON ingestion_records (external_member_ref);
CREATE INDEX idx_ingestion_records_corr
    ON ingestion_records (correlation_id);

CREATE TABLE ingestion_validation_errors (
    error_id       BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    batch_id       CHAR(36)        NOT NULL,
    record_id      CHAR(36)        NULL,
    segment_id     VARCHAR(16)     NULL,
    field_path     VARCHAR(128)    NOT NULL,
    error_code     VARCHAR(64)     NOT NULL,
    error_message  VARCHAR(512)    NOT NULL,
    severity       ENUM('ERROR', 'WARNING') NOT NULL DEFAULT 'ERROR',
    created_at     DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_ingestion_validation_errors PRIMARY KEY (error_id),
    CONSTRAINT fk_ive_batch FOREIGN KEY (batch_id)
        REFERENCES ingestion_batches (batch_id) ON DELETE CASCADE,
    CONSTRAINT fk_ive_record FOREIGN KEY (record_id)
        REFERENCES ingestion_records (record_id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_ive_batch_severity
    ON ingestion_validation_errors (batch_id, severity);
CREATE INDEX idx_ive_record_id
    ON ingestion_validation_errors (record_id);

CREATE TABLE outbox_events (
    id             BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    event_id       CHAR(36)        NOT NULL,
    aggregate_type VARCHAR(64)     NOT NULL,
    aggregate_id   VARCHAR(64)     NOT NULL,
    event_type     VARCHAR(128)    NOT NULL,
    topic          VARCHAR(128)    NOT NULL,
    partition_key  VARCHAR(128)    NOT NULL,
    payload        JSON            NOT NULL,
    headers        JSON            NULL,
    status         ENUM('PENDING', 'PUBLISHED', 'FAILED') NOT NULL DEFAULT 'PENDING',
    retry_count    INT UNSIGNED    NOT NULL DEFAULT 0,
    last_error     VARCHAR(512)    NULL,
    created_at     DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    published_at   DATETIME(6)     NULL,
    CONSTRAINT pk_ingestion_outbox PRIMARY KEY (id),
    CONSTRAINT uq_ingestion_outbox_event_id UNIQUE (event_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_ingestion_outbox_status_created
    ON outbox_events (status, created_at);
```

---

## 3. `hc_membership_db` (Membership Service)

### ER Diagram

```mermaid
erDiagram
    SUBSCRIBERS ||--o{ DEPENDENTS : covers
    SUBSCRIBERS ||--o{ MEMBER_ENROLLMENTS : holds
    DEPENDENTS ||--o{ MEMBER_ENROLLMENTS : enrolled_in
    SUBSCRIBERS ||--o| MEMBER_CARD_PREFERENCES : configures

    SUBSCRIBERS {
        char(36) subscriber_id PK
        varchar(32) member_uid UK
        varchar(64) external_subscriber_id UK
        char(64) ssn_hash
        char(4) ssn_last4
        varchar(80) first_name
        varchar(80) last_name
        date date_of_birth
        enum gender_code
        varchar(255) email
        varchar(20) phone_number
        varchar(10) preferred_language
        varchar(160) address_line1
        varchar(80) city
        char(2) state_code
        varchar(16) postal_code
        enum status
        int version
    }

    DEPENDENTS {
        char(36) dependent_id PK
        varchar(32) member_uid UK
        char(36) subscriber_id FK
        varchar(64) external_dependent_id
        enum relationship_code
        varchar(80) first_name
        varchar(80) last_name
        date date_of_birth
        enum gender_code
        enum status
    }

    MEMBER_ENROLLMENTS {
        char(36) enrollment_id PK
        char(36) subscriber_id FK
        char(36) dependent_id FK
        varchar(32) plan_code
        varchar(32) group_number
        varchar(32) subgroup_number
        enum coverage_tier
        char(36) pcp_provider_id
        char(10) pcp_npi
        date effective_date
        date termination_date
        varchar(8) maintenance_type_code
        enum enrollment_status
        boolean card_trigger_eligible
        char(36) source_batch_id
    }

    MEMBER_CARD_PREFERENCES {
        char(36) preference_id PK
        char(36) subscriber_id FK
        enum delivery_channel
        boolean paperless_consent
        datetime(6) consent_timestamp
        varchar(255) preferred_email
        varchar(20) preferred_phone
    }

    OUTBOX_EVENTS {
        bigint id PK
        char(36) event_id UK
        varchar(64) aggregate_type
        varchar(64) aggregate_id
        varchar(128) event_type
        varchar(128) topic
        json payload
        enum status
    }
```

### Flyway `V1__init.sql` (`hc_membership_db`)

```sql
-- Flyway V1__init.sql for hc_membership_db
-- Engine: MySQL 8.0+

CREATE TABLE subscribers (
    subscriber_id           CHAR(36)     NOT NULL,
    member_uid              VARCHAR(32)  NOT NULL,
    external_subscriber_id  VARCHAR(64)  NOT NULL,
    ssn_hash                CHAR(64)     NULL,
    ssn_last4               CHAR(4)      NULL,
    first_name              VARCHAR(80)  NOT NULL,
    middle_name             VARCHAR(80)  NULL,
    last_name               VARCHAR(80)  NOT NULL,
    suffix                  VARCHAR(16)  NULL,
    date_of_birth           DATE         NOT NULL,
    gender_code             ENUM('M', 'F', 'U', 'X') NOT NULL DEFAULT 'U',
    email                   VARCHAR(255) NULL,
    phone_number            VARCHAR(20)  NULL,
    preferred_language      VARCHAR(10)  NOT NULL DEFAULT 'en-US',
    address_line1           VARCHAR(160) NOT NULL,
    address_line2           VARCHAR(160) NULL,
    city                    VARCHAR(80)  NOT NULL,
    state_code              CHAR(2)      NOT NULL,
    postal_code             VARCHAR(16)  NOT NULL,
    country_code            CHAR(2)      NOT NULL DEFAULT 'US',
    status                  ENUM('ACTIVE', 'INACTIVE', 'TERMINATED', 'COBRA') NOT NULL DEFAULT 'ACTIVE',
    version                 INT UNSIGNED NOT NULL DEFAULT 1,
    created_at              DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at              DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_subscribers PRIMARY KEY (subscriber_id),
    CONSTRAINT uq_subscribers_member_uid UNIQUE (member_uid),
    CONSTRAINT uq_subscribers_ext_id UNIQUE (external_subscriber_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_subscribers_name_dob
    ON subscribers (last_name, first_name, date_of_birth);
CREATE INDEX idx_subscribers_status
    ON subscribers (status);

CREATE TABLE dependents (
    dependent_id           CHAR(36)    NOT NULL,
    member_uid             VARCHAR(32) NOT NULL,
    subscriber_id          CHAR(36)    NOT NULL,
    external_dependent_id  VARCHAR(64) NULL,
    relationship_code      ENUM('SPOUSE', 'CHILD', 'DOMESTIC_PARTNER', 'OTHER') NOT NULL,
    first_name             VARCHAR(80) NOT NULL,
    middle_name            VARCHAR(80) NULL,
    last_name              VARCHAR(80) NOT NULL,
    date_of_birth          DATE        NOT NULL,
    gender_code            ENUM('M', 'F', 'U', 'X') NOT NULL DEFAULT 'U',
    status                 ENUM('ACTIVE', 'INACTIVE', 'TERMINATED') NOT NULL DEFAULT 'ACTIVE',
    created_at             DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at             DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_dependents PRIMARY KEY (dependent_id),
    CONSTRAINT uq_dependents_member_uid UNIQUE (member_uid),
    CONSTRAINT fk_dependents_subscriber FOREIGN KEY (subscriber_id)
        REFERENCES subscribers (subscriber_id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_dependents_subscriber
    ON dependents (subscriber_id, status);

CREATE TABLE member_enrollments (
    enrollment_id          CHAR(36)    NOT NULL,
    subscriber_id          CHAR(36)    NOT NULL,
    dependent_id           CHAR(36)    NULL,
    plan_code              VARCHAR(32) NOT NULL,
    group_number           VARCHAR(32) NOT NULL,
    subgroup_number        VARCHAR(32) NULL,
    class_code             VARCHAR(16) NULL,
    coverage_tier          ENUM('INDIVIDUAL', 'EMPLOYEE_SPOUSE', 'EMPLOYEE_CHILDREN', 'FAMILY') NOT NULL,
    pcp_provider_id        CHAR(36)    NULL,
    pcp_npi                CHAR(10)    NULL,
    effective_date         DATE        NOT NULL,
    termination_date       DATE        NULL,
    maintenance_type_code  VARCHAR(8)  NOT NULL DEFAULT '021',
    enrollment_status      ENUM('ACTIVE', 'PENDING', 'TERMED', 'CANCELLED') NOT NULL DEFAULT 'ACTIVE',
    card_trigger_eligible  BOOLEAN     NOT NULL DEFAULT TRUE,
    source_batch_id        CHAR(36)    NULL,
    created_at             DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at             DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_member_enrollments PRIMARY KEY (enrollment_id),
    CONSTRAINT fk_enrollments_subscriber FOREIGN KEY (subscriber_id)
        REFERENCES subscribers (subscriber_id) ON DELETE CASCADE,
    CONSTRAINT fk_enrollments_dependent FOREIGN KEY (dependent_id)
        REFERENCES dependents (dependent_id) ON DELETE CASCADE,
    CONSTRAINT chk_enrollments_dates CHECK (termination_date IS NULL OR termination_date >= effective_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_enrollments_sub_status
    ON member_enrollments (subscriber_id, enrollment_status, effective_date);
CREATE INDEX idx_enrollments_plan_group
    ON member_enrollments (group_number, plan_code);
CREATE INDEX idx_enrollments_pcp_npi
    ON member_enrollments (pcp_npi);

CREATE TABLE member_card_preferences (
    preference_id          CHAR(36)     NOT NULL,
    subscriber_id          CHAR(36)     NOT NULL,
    delivery_channel       ENUM('BOTH', 'DIGITAL_ONLY', 'PHYSICAL_ONLY') NOT NULL DEFAULT 'BOTH',
    paperless_consent      BOOLEAN      NOT NULL DEFAULT FALSE,
    consent_timestamp      DATETIME(6)  NULL,
    preferred_email        VARCHAR(255) NULL,
    preferred_phone        VARCHAR(20)  NULL,
    mailing_override_json  JSON         NULL,
    created_at             DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at             DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_member_card_preferences PRIMARY KEY (preference_id),
    CONSTRAINT uq_mcp_subscriber UNIQUE (subscriber_id),
    CONSTRAINT fk_mcp_subscriber FOREIGN KEY (subscriber_id)
        REFERENCES subscribers (subscriber_id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE outbox_events (
    id             BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    event_id       CHAR(36)        NOT NULL,
    aggregate_type VARCHAR(64)     NOT NULL,
    aggregate_id   VARCHAR(64)     NOT NULL,
    event_type     VARCHAR(128)    NOT NULL,
    topic          VARCHAR(128)    NOT NULL,
    partition_key  VARCHAR(128)    NOT NULL,
    payload        JSON            NOT NULL,
    headers        JSON            NULL,
    status         ENUM('PENDING', 'PUBLISHED', 'FAILED') NOT NULL DEFAULT 'PENDING',
    retry_count    INT UNSIGNED    NOT NULL DEFAULT 0,
    last_error     VARCHAR(512)    NULL,
    created_at     DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    published_at   DATETIME(6)     NULL,
    CONSTRAINT pk_membership_outbox PRIMARY KEY (id),
    CONSTRAINT uq_membership_outbox_event_id UNIQUE (event_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_membership_outbox_status_created
    ON outbox_events (status, created_at);
```

---

## 4. `hc_provider_db` (Provider Service)

### ER Diagram

```mermaid
erDiagram
    PROVIDERS ||--o{ PROVIDER_LOCATIONS : practices_at
    PROVIDERS ||--o{ PROVIDER_NETWORK_AFFILIATIONS : participates_in
    NETWORKS ||--o{ PROVIDER_NETWORK_AFFILIATIONS : includes
    PROVIDER_LOCATIONS ||--o{ PROVIDER_NETWORK_AFFILIATIONS : scoped_to

    PROVIDERS {
        char(36) provider_id PK
        char(10) npi UK
        varchar(20) tax_id
        varchar(80) first_name
        varchar(80) last_name
        varchar(32) credentials
        varchar(160) organization_name
        enum provider_type
        varchar(16) specialty_code
        varchar(120) specialty_name
        boolean accepting_new_patients
        enum status
    }

    PROVIDER_LOCATIONS {
        char(36) location_id PK
        char(36) provider_id FK
        varchar(160) location_name
        varchar(160) address_line1
        varchar(80) city
        char(2) state_code
        varchar(16) postal_code
        varchar(20) phone_number
        boolean is_primary
    }

    NETWORKS {
        char(36) network_id PK
        varchar(32) network_code UK
        varchar(120) network_name
        enum network_type
        char(2) state_code
        date effective_date
        date termination_date
        enum status
    }

    PROVIDER_NETWORK_AFFILIATIONS {
        char(36) affiliation_id PK
        char(36) provider_id FK
        char(36) network_id FK
        char(36) location_id FK
        boolean pcp_eligible
        varchar(16) tier_code
        date effective_date
        date termination_date
        enum status
    }
```

### Flyway `V1__init.sql` (`hc_provider_db`)

```sql
-- Flyway V1__init.sql for hc_provider_db
-- Engine: MySQL 8.0+

CREATE TABLE providers (
    provider_id             CHAR(36)     NOT NULL,
    npi                     CHAR(10)     NOT NULL,
    tax_id                  VARCHAR(20)  NULL,
    first_name              VARCHAR(80)  NULL,
    middle_name             VARCHAR(80)  NULL,
    last_name               VARCHAR(80)  NULL,
    credentials             VARCHAR(32)  NULL,
    organization_name       VARCHAR(160) NULL,
    provider_type           ENUM('INDIVIDUAL', 'FACILITY', 'GROUP') NOT NULL DEFAULT 'INDIVIDUAL',
    specialty_code          VARCHAR(16)  NOT NULL,
    specialty_name          VARCHAR(120) NOT NULL,
    accepting_new_patients  BOOLEAN      NOT NULL DEFAULT TRUE,
    status                  ENUM('ACTIVE', 'INACTIVE', 'SUSPENDED') NOT NULL DEFAULT 'ACTIVE',
    created_at              DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at              DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_providers PRIMARY KEY (provider_id),
    CONSTRAINT uq_providers_npi UNIQUE (npi),
    CONSTRAINT chk_providers_npi_digits CHECK (npi REGEXP '^[0-9]{10}$')
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_providers_name
    ON providers (last_name, first_name);
CREATE INDEX idx_providers_specialty_status
    ON providers (specialty_code, status);

CREATE TABLE provider_locations (
    location_id        CHAR(36)     NOT NULL,
    provider_id        CHAR(36)     NOT NULL,
    location_name      VARCHAR(160) NOT NULL,
    address_line1      VARCHAR(160) NOT NULL,
    address_line2      VARCHAR(160) NULL,
    city               VARCHAR(80)  NOT NULL,
    state_code         CHAR(2)      NOT NULL,
    postal_code        VARCHAR(16)  NOT NULL,
    phone_number       VARCHAR(20)  NOT NULL,
    fax_number         VARCHAR(20)  NULL,
    is_primary         BOOLEAN      NOT NULL DEFAULT FALSE,
    office_hours_json  JSON         NULL,
    created_at         DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at         DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_provider_locations PRIMARY KEY (location_id),
    CONSTRAINT fk_pl_provider FOREIGN KEY (provider_id)
        REFERENCES providers (provider_id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_pl_provider_primary
    ON provider_locations (provider_id, is_primary);
CREATE INDEX idx_pl_geo
    ON provider_locations (state_code, postal_code);

CREATE TABLE networks (
    network_id        CHAR(36)     NOT NULL,
    network_code      VARCHAR(32)  NOT NULL,
    network_name      VARCHAR(120) NOT NULL,
    network_type      ENUM('HMO', 'PPO', 'EPO', 'POS', 'MEDICAID', 'MEDICARE_ADV') NOT NULL,
    state_code        CHAR(2)      NULL,
    effective_date    DATE         NOT NULL,
    termination_date  DATE         NULL,
    status            ENUM('ACTIVE', 'INACTIVE') NOT NULL DEFAULT 'ACTIVE',
    created_at        DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at        DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_networks PRIMARY KEY (network_id),
    CONSTRAINT uq_networks_code UNIQUE (network_code),
    CONSTRAINT chk_networks_dates CHECK (termination_date IS NULL OR termination_date >= effective_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE provider_network_affiliations (
    affiliation_id    CHAR(36)    NOT NULL,
    provider_id       CHAR(36)    NOT NULL,
    network_id        CHAR(36)    NOT NULL,
    location_id       CHAR(36)    NOT NULL,
    pcp_eligible      BOOLEAN     NOT NULL DEFAULT TRUE,
    tier_code         VARCHAR(16) NOT NULL DEFAULT 'TIER_1',
    effective_date    DATE        NOT NULL,
    termination_date  DATE        NULL,
    status            ENUM('ACTIVE', 'INACTIVE') NOT NULL DEFAULT 'ACTIVE',
    created_at        DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at        DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_pna PRIMARY KEY (affiliation_id),
    CONSTRAINT uq_pna_provider_net_loc UNIQUE (provider_id, network_id, location_id),
    CONSTRAINT fk_pna_provider FOREIGN KEY (provider_id)
        REFERENCES providers (provider_id) ON DELETE CASCADE,
    CONSTRAINT fk_pna_network FOREIGN KEY (network_id)
        REFERENCES networks (network_id) ON DELETE CASCADE,
    CONSTRAINT fk_pna_location FOREIGN KEY (location_id)
        REFERENCES provider_locations (location_id) ON DELETE CASCADE,
    CONSTRAINT chk_pna_dates CHECK (termination_date IS NULL OR termination_date >= effective_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_pna_network_pcp
    ON provider_network_affiliations (network_id, pcp_eligible, status);
```

---

## 5. `hc_plan_db` (Plan & Benefits Service)

### ER Diagram

```mermaid
erDiagram
    EMPLOYER_GROUPS ||--o{ GROUP_PLAN_ASSIGNMENTS : sponsors
    BENEFIT_PLANS ||--o{ GROUP_PLAN_ASSIGNMENTS : assigned_to
    BENEFIT_PLANS ||--o{ PLAN_COST_SHARES : defines

    EMPLOYER_GROUPS {
        char(36) group_id PK
        varchar(32) group_number UK
        varchar(160) group_name
        varchar(20) tax_id
        varchar(255) account_manager_email
        enum status
        date effective_date
        date termination_date
    }

    BENEFIT_PLANS {
        char(36) plan_id PK
        varchar(32) plan_code UK
        varchar(120) plan_name
        varchar(120) marketing_name
        enum product_line
        enum plan_type
        varchar(32) network_code
        varchar(16) rx_bin
        varchar(16) rx_pcn
        varchar(32) rx_group
        varchar(16) payer_id_edi
        varchar(20) customer_service_phone
        smallint plan_year
        enum status
    }

    PLAN_COST_SHARES {
        char(36) cost_share_id PK
        char(36) plan_id FK
        enum benefit_category
        varchar(64) display_label
        decimal(10,2) copay_amount
        decimal(5,2) coinsurance_pct
        decimal(10,2) deductible_amount
        int display_order
        boolean show_on_card
    }

    GROUP_PLAN_ASSIGNMENTS {
        char(36) assignment_id PK
        char(36) group_id FK
        char(36) plan_id FK
        varchar(32) subgroup_number
        varchar(64) card_template_code
        varchar(128) branding_logo_key
        date effective_date
        date termination_date
        enum status
    }
```

### Flyway `V1__init.sql` (`hc_plan_db`)

```sql
-- Flyway V1__init.sql for hc_plan_db
-- Engine: MySQL 8.0+

CREATE TABLE employer_groups (
    group_id               CHAR(36)     NOT NULL,
    group_number           VARCHAR(32)  NOT NULL,
    group_name             VARCHAR(160) NOT NULL,
    tax_id                 VARCHAR(20)  NULL,
    account_manager_email  VARCHAR(255) NULL,
    status                 ENUM('ACTIVE', 'INACTIVE', 'TERMED') NOT NULL DEFAULT 'ACTIVE',
    effective_date         DATE         NOT NULL,
    termination_date       DATE         NULL,
    created_at             DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at             DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_employer_groups PRIMARY KEY (group_id),
    CONSTRAINT uq_employer_groups_number UNIQUE (group_number),
    CONSTRAINT chk_employer_groups_dates CHECK (termination_date IS NULL OR termination_date >= effective_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE benefit_plans (
    plan_id                 CHAR(36)     NOT NULL,
    plan_code               VARCHAR(32)  NOT NULL,
    plan_name               VARCHAR(120) NOT NULL,
    marketing_name          VARCHAR(120) NOT NULL,
    product_line            ENUM('COMMERCIAL', 'MEDICARE', 'MEDICAID', 'ACA_EXCHANGE') NOT NULL,
    plan_type               ENUM('HMO', 'PPO', 'EPO', 'HDHP', 'POS') NOT NULL,
    network_code            VARCHAR(32)  NOT NULL,
    rx_bin                  VARCHAR(16)  NOT NULL,
    rx_pcn                  VARCHAR(16)  NOT NULL,
    rx_group                VARCHAR(32)  NOT NULL,
    payer_id_edi            VARCHAR(16)  NOT NULL,
    customer_service_phone  VARCHAR(20)  NOT NULL,
    nurse_line_phone        VARCHAR(20)  NULL,
    provider_service_phone  VARCHAR(20)  NOT NULL,
    claims_mailing_address  VARCHAR(255) NOT NULL,
    plan_year               SMALLINT UNSIGNED NOT NULL,
    status                  ENUM('ACTIVE', 'RETIRED', 'DRAFT') NOT NULL DEFAULT 'ACTIVE',
    created_at              DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at              DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_benefit_plans PRIMARY KEY (plan_id),
    CONSTRAINT uq_benefit_plans_code UNIQUE (plan_code)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_benefit_plans_year_status
    ON benefit_plans (plan_year, status);
CREATE INDEX idx_benefit_plans_network
    ON benefit_plans (network_code);

CREATE TABLE plan_cost_shares (
    cost_share_id      CHAR(36)      NOT NULL,
    plan_id            CHAR(36)      NOT NULL,
    benefit_category   ENUM(
                           'PCP_VISIT', 'SPECIALIST_VISIT', 'URGENT_CARE', 'ER_VISIT',
                           'RX_GENERIC', 'RX_BRAND', 'DEDUCTIBLE_IND', 'DEDUCTIBLE_FAM',
                           'OOP_MAX_IND', 'OOP_MAX_FAM'
                       ) NOT NULL,
    display_label      VARCHAR(64)   NOT NULL,
    copay_amount       DECIMAL(10,2) NULL,
    coinsurance_pct    DECIMAL(5,2)  NULL,
    deductible_amount  DECIMAL(10,2) NULL,
    display_order      INT UNSIGNED  NOT NULL DEFAULT 1,
    show_on_card       BOOLEAN       NOT NULL DEFAULT TRUE,
    created_at         DATETIME(6)   NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at         DATETIME(6)   NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_plan_cost_shares PRIMARY KEY (cost_share_id),
    CONSTRAINT uq_pcs_plan_category UNIQUE (plan_id, benefit_category),
    CONSTRAINT fk_pcs_plan FOREIGN KEY (plan_id)
        REFERENCES benefit_plans (plan_id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_pcs_plan_card_order
    ON plan_cost_shares (plan_id, show_on_card, display_order);

CREATE TABLE group_plan_assignments (
    assignment_id       CHAR(36)     NOT NULL,
    group_id            CHAR(36)     NOT NULL,
    plan_id             CHAR(36)     NOT NULL,
    subgroup_number     VARCHAR(32)  NOT NULL DEFAULT 'DEFAULT',
    card_template_code  VARCHAR(64)  NOT NULL,
    branding_logo_key   VARCHAR(128) NULL,
    effective_date      DATE         NOT NULL,
    termination_date    DATE         NULL,
    status              ENUM('ACTIVE', 'INACTIVE') NOT NULL DEFAULT 'ACTIVE',
    created_at          DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at          DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_gpa PRIMARY KEY (assignment_id),
    CONSTRAINT uq_gpa_group_plan_sub UNIQUE (group_id, plan_id, subgroup_number),
    CONSTRAINT fk_gpa_group FOREIGN KEY (group_id)
        REFERENCES employer_groups (group_id) ON DELETE CASCADE,
    CONSTRAINT fk_gpa_plan FOREIGN KEY (plan_id)
        REFERENCES benefit_plans (plan_id) ON DELETE CASCADE,
    CONSTRAINT chk_gpa_dates CHECK (termination_date IS NULL OR termination_date >= effective_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_gpa_status_dates
    ON group_plan_assignments (status, effective_date, termination_date);
```

---

## 6. `hc_orchestrator_db` (Orchestrator Service)

### ER Diagram

```mermaid
erDiagram
    CARD_WORKFLOWS ||--o{ WORKFLOW_STEP_LOGS : records

    CARD_WORKFLOWS {
        char(36) workflow_id PK
        varchar(128) idempotency_key UK
        char(36) correlation_id
        enum trigger_source
        char(36) subscriber_id
        char(36) enrollment_id
        varchar(32) member_uid
        varchar(32) plan_code
        varchar(32) group_number
        enum reason_code
        enum current_state
        char(36) document_id
        int retry_count
        int max_retries
        json snapshot_payload
        datetime(6) initiated_at
        datetime(6) completed_at
    }

    WORKFLOW_STEP_LOGS {
        bigint step_log_id PK
        char(36) workflow_id FK
        varchar(64) step_name
        varchar(32) from_state
        varchar(32) to_state
        enum step_status
        varchar(64) external_ref_id
        varchar(64) error_code
        varchar(512) error_message
        int duration_ms
        datetime(6) executed_at
    }

    OUTBOX_EVENTS {
        bigint id PK
        char(36) event_id UK
        varchar(64) aggregate_type
        varchar(64) aggregate_id
        varchar(128) event_type
        varchar(128) topic
        json payload
        enum status
    }
```

### Flyway `V1__init.sql` (`hc_orchestrator_db`)

```sql
-- Flyway V1__init.sql for hc_orchestrator_db
-- Engine: MySQL 8.0+

CREATE TABLE card_workflows (
    workflow_id       CHAR(36)     NOT NULL,
    idempotency_key   VARCHAR(128) NOT NULL,
    correlation_id    CHAR(36)     NOT NULL,
    trigger_source    ENUM('ENROLLMENT_EVENT', 'MEMBER_PORTAL', 'ADMIN_REISSUE', 'BATCH_RENEWAL') NOT NULL,
    subscriber_id     CHAR(36)     NOT NULL,
    enrollment_id     CHAR(36)     NOT NULL,
    member_uid        VARCHAR(32)  NOT NULL,
    plan_code         VARCHAR(32)  NOT NULL,
    group_number      VARCHAR(32)  NOT NULL,
    reason_code       ENUM('NEW_ENROLLMENT', 'PLAN_CHANGE', 'PCP_CHANGE', 'LOST_CARD', 'RENEWAL', 'DEMOGRAPHIC_UPDATE') NOT NULL,
    current_state     ENUM(
                          'INITIATED', 'ENRICHING_DATA', 'DATA_READY',
                          'GENERATION_REQUESTED', 'DOCUMENT_STORED',
                          'NOTIFICATION_REQUESTED', 'COMPLETED', 'FAILED', 'CANCELLED'
                      ) NOT NULL DEFAULT 'INITIATED',
    document_id       CHAR(36)     NULL,
    retry_count       INT UNSIGNED NOT NULL DEFAULT 0,
    max_retries       INT UNSIGNED NOT NULL DEFAULT 3,
    failure_reason    VARCHAR(512) NULL,
    snapshot_payload  JSON         NULL,
    initiated_at      DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    completed_at      DATETIME(6)  NULL,
    updated_at        DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_card_workflows PRIMARY KEY (workflow_id),
    CONSTRAINT uq_card_workflows_idempotency UNIQUE (idempotency_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_cw_subscriber_state
    ON card_workflows (subscriber_id, current_state);
CREATE INDEX idx_cw_state_updated
    ON card_workflows (current_state, updated_at);
CREATE INDEX idx_cw_correlation
    ON card_workflows (correlation_id);

CREATE TABLE workflow_step_logs (
    step_log_id      BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    workflow_id      CHAR(36)        NOT NULL,
    step_name        VARCHAR(64)     NOT NULL,
    from_state       VARCHAR(32)     NOT NULL,
    to_state         VARCHAR(32)     NOT NULL,
    step_status      ENUM('STARTED', 'SUCCEEDED', 'FAILED', 'COMPENSATED', 'RETRYING') NOT NULL,
    external_ref_id  VARCHAR(64)     NULL,
    error_code       VARCHAR(64)     NULL,
    error_message    VARCHAR(512)    NULL,
    duration_ms      INT UNSIGNED    NULL,
    executed_at      DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_workflow_step_logs PRIMARY KEY (step_log_id),
    CONSTRAINT fk_wsl_workflow FOREIGN KEY (workflow_id)
        REFERENCES card_workflows (workflow_id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_wsl_workflow_executed
    ON workflow_step_logs (workflow_id, executed_at);

CREATE TABLE outbox_events (
    id             BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    event_id       CHAR(36)        NOT NULL,
    aggregate_type VARCHAR(64)     NOT NULL,
    aggregate_id   VARCHAR(64)     NOT NULL,
    event_type     VARCHAR(128)    NOT NULL,
    topic          VARCHAR(128)    NOT NULL,
    partition_key  VARCHAR(128)    NOT NULL,
    payload        JSON            NOT NULL,
    headers        JSON            NULL,
    status         ENUM('PENDING', 'PUBLISHED', 'FAILED') NOT NULL DEFAULT 'PENDING',
    retry_count    INT UNSIGNED    NOT NULL DEFAULT 0,
    last_error     VARCHAR(512)    NULL,
    created_at     DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    published_at   DATETIME(6)     NULL,
    CONSTRAINT pk_orchestrator_outbox PRIMARY KEY (id),
    CONSTRAINT uq_orchestrator_outbox_event_id UNIQUE (event_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_orchestrator_outbox_status_created
    ON outbox_events (status, created_at);
```

---

## 7. `hc_generation_db` (Generation Service)

### ER Diagram

```mermaid
erDiagram
    CARD_TEMPLATES ||--o{ GENERATION_JOBS : renders_with
    GENERATION_JOBS ||--o{ GENERATED_ARTIFACTS : produces

    CARD_TEMPLATES {
        char(36) template_id PK
        varchar(64) template_code
        int template_version
        varchar(120) template_name
        json output_formats
        varchar(512) html_template_uri
        varchar(512) css_stylesheet_uri
        json asset_manifest
        enum status
        date effective_date
    }

    GENERATION_JOBS {
        char(36) job_id PK
        char(36) workflow_id UK
        varchar(128) idempotency_key UK
        char(36) template_id FK
        varchar(32) member_uid
        char(36) subscriber_id
        varchar(32) card_number
        enum render_format
        json input_data_snapshot
        varchar(256) barcode_payload
        varchar(512) qr_code_payload
        enum status
        int attempt_count
        int render_duration_ms
        datetime(6) queued_at
        datetime(6) completed_at
    }

    GENERATED_ARTIFACTS {
        char(36) artifact_id PK
        char(36) job_id FK
        enum artifact_type
        varchar(255) file_name
        varchar(128) mime_type
        bigint file_size_bytes
        char(64) sha256_checksum
        char(36) document_id
        varchar(512) storage_uri
    }

    OUTBOX_EVENTS {
        bigint id PK
        char(36) event_id UK
        varchar(64) aggregate_type
        varchar(64) aggregate_id
        varchar(128) event_type
        varchar(128) topic
        json payload
        enum status
    }
```

### Flyway `V1__init.sql` (`hc_generation_db`)

```sql
-- Flyway V1__init.sql for hc_generation_db
-- Engine: MySQL 8.0+

CREATE TABLE card_templates (
    template_id         CHAR(36)     NOT NULL,
    template_code       VARCHAR(64)  NOT NULL,
    template_version    INT UNSIGNED NOT NULL DEFAULT 1,
    template_name       VARCHAR(120) NOT NULL,
    output_formats      JSON         NOT NULL,
    html_template_uri   VARCHAR(512) NOT NULL,
    css_stylesheet_uri  VARCHAR(512) NULL,
    asset_manifest      JSON         NULL,
    status              ENUM('DRAFT', 'ACTIVE', 'DEPRECATED') NOT NULL DEFAULT 'DRAFT',
    effective_date      DATE         NOT NULL,
    created_by          VARCHAR(80)  NOT NULL,
    created_at          DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at          DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_card_templates PRIMARY KEY (template_id),
    CONSTRAINT uq_card_templates_code_ver UNIQUE (template_code, template_version)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_card_templates_status
    ON card_templates (template_code, status);

CREATE TABLE generation_jobs (
    job_id               CHAR(36)     NOT NULL,
    workflow_id          CHAR(36)     NOT NULL,
    idempotency_key      VARCHAR(128) NOT NULL,
    template_id          CHAR(36)     NOT NULL,
    member_uid           VARCHAR(32)  NOT NULL,
    subscriber_id        CHAR(36)     NOT NULL,
    card_number          VARCHAR(32)  NOT NULL,
    render_format        ENUM('PDF', 'PNG_BUNDLE', 'PDF_AND_PNG', 'WALLET_PASS') NOT NULL DEFAULT 'PDF_AND_PNG',
    input_data_snapshot  JSON         NOT NULL,
    barcode_payload      VARCHAR(256) NULL,
    qr_code_payload      VARCHAR(512) NULL,
    status               ENUM('QUEUED', 'RENDERING', 'COMPLETED', 'FAILED') NOT NULL DEFAULT 'QUEUED',
    attempt_count        INT UNSIGNED NOT NULL DEFAULT 0,
    error_code           VARCHAR(64)  NULL,
    error_message        VARCHAR(512) NULL,
    render_duration_ms   INT UNSIGNED NULL,
    queued_at            DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    completed_at         DATETIME(6)  NULL,
    updated_at           DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_generation_jobs PRIMARY KEY (job_id),
    CONSTRAINT uq_generation_jobs_workflow UNIQUE (workflow_id),
    CONSTRAINT uq_generation_jobs_idempotency UNIQUE (idempotency_key),
    CONSTRAINT fk_gj_template FOREIGN KEY (template_id)
        REFERENCES card_templates (template_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_gj_status_queued
    ON generation_jobs (status, queued_at);
CREATE INDEX idx_gj_subscriber
    ON generation_jobs (subscriber_id);

CREATE TABLE generated_artifacts (
    artifact_id      CHAR(36)        NOT NULL,
    job_id           CHAR(36)        NOT NULL,
    artifact_type    ENUM('CARD_PDF', 'FRONT_PNG', 'BACK_PNG', 'WALLET_PKPASS') NOT NULL,
    file_name        VARCHAR(255)    NOT NULL,
    mime_type        VARCHAR(128)    NOT NULL,
    file_size_bytes  BIGINT UNSIGNED NOT NULL,
    sha256_checksum  CHAR(64)        NOT NULL,
    document_id      CHAR(36)        NULL,
    storage_uri      VARCHAR(512)    NOT NULL,
    created_at       DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_generated_artifacts PRIMARY KEY (artifact_id),
    CONSTRAINT uq_ga_job_type UNIQUE (job_id, artifact_type),
    CONSTRAINT fk_ga_job FOREIGN KEY (job_id)
        REFERENCES generation_jobs (job_id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_ga_document_id
    ON generated_artifacts (document_id);

CREATE TABLE outbox_events (
    id             BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    event_id       CHAR(36)        NOT NULL,
    aggregate_type VARCHAR(64)     NOT NULL,
    aggregate_id   VARCHAR(64)     NOT NULL,
    event_type     VARCHAR(128)    NOT NULL,
    topic          VARCHAR(128)    NOT NULL,
    partition_key  VARCHAR(128)    NOT NULL,
    payload        JSON            NOT NULL,
    headers        JSON            NULL,
    status         ENUM('PENDING', 'PUBLISHED', 'FAILED') NOT NULL DEFAULT 'PENDING',
    retry_count    INT UNSIGNED    NOT NULL DEFAULT 0,
    last_error     VARCHAR(512)    NULL,
    created_at     DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    published_at   DATETIME(6)     NULL,
    CONSTRAINT pk_generation_outbox PRIMARY KEY (id),
    CONSTRAINT uq_generation_outbox_event_id UNIQUE (event_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_generation_outbox_status_created
    ON outbox_events (status, created_at);
```

---

## 8. `hc_document_db` (Document Service)

### ER Diagram

```mermaid
erDiagram
    DOCUMENT_RETENTION_POLICIES ||--o{ DOCUMENTS : governs
    DOCUMENTS ||--o{ DOCUMENT_ACCESS_LOGS : audits

    DOCUMENT_RETENTION_POLICIES {
        char(36) policy_id PK
        enum document_type
        enum product_line
        int retention_days
        int archive_after_days
        boolean legal_hold_override
        enum status
    }

    DOCUMENTS {
        char(36) document_id PK
        varchar(64) document_uid UK
        char(36) workflow_id
        char(36) job_id
        char(36) subscriber_id
        varchar(32) member_uid
        char(36) policy_id FK
        enum document_type
        varchar(255) file_name
        varchar(128) mime_type
        bigint file_size_bytes
        char(64) sha256_checksum
        enum storage_provider
        varchar(128) storage_bucket
        varchar(512) storage_key
        varchar(32) encryption_algorithm
        int version_no
        boolean is_latest
        enum status
        datetime(6) expires_at
    }

    DOCUMENT_ACCESS_LOGS {
        bigint access_log_id PK
        char(36) document_id FK
        varchar(64) actor_id
        enum actor_type
        enum action
        varchar(45) client_ip
        varchar(255) user_agent
        char(36) correlation_id
        datetime(6) accessed_at
    }

    OUTBOX_EVENTS {
        bigint id PK
        char(36) event_id UK
        varchar(64) aggregate_type
        varchar(64) aggregate_id
        varchar(128) event_type
        varchar(128) topic
        json payload
        enum status
    }
```

### Flyway `V1__init.sql` (`hc_document_db`)

```sql
-- Flyway V1__init.sql for hc_document_db
-- Engine: MySQL 8.0+

CREATE TABLE document_retention_policies (
    policy_id            CHAR(36)     NOT NULL,
    document_type        ENUM('ID_CARD_PDF', 'ID_CARD_FRONT_PNG', 'ID_CARD_BACK_PNG', 'WALLET_PASS', 'EOB_INSERT') NOT NULL,
    product_line         ENUM('COMMERCIAL', 'MEDICARE', 'MEDICAID', 'ACA_EXCHANGE', 'ALL') NOT NULL DEFAULT 'ALL',
    retention_days       INT UNSIGNED NOT NULL,
    archive_after_days   INT UNSIGNED NOT NULL,
    legal_hold_override  BOOLEAN      NOT NULL DEFAULT FALSE,
    status               ENUM('ACTIVE', 'INACTIVE') NOT NULL DEFAULT 'ACTIVE',
    created_at           DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at           DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_drp PRIMARY KEY (policy_id),
    CONSTRAINT uq_drp_type_line UNIQUE (document_type, product_line),
    CONSTRAINT chk_drp_days CHECK (archive_after_days <= retention_days)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE documents (
    document_id           CHAR(36)        NOT NULL,
    document_uid          VARCHAR(64)     NOT NULL,
    workflow_id           CHAR(36)        NOT NULL,
    job_id                CHAR(36)        NOT NULL,
    subscriber_id         CHAR(36)        NOT NULL,
    member_uid            VARCHAR(32)     NOT NULL,
    policy_id             CHAR(36)        NULL,
    document_type         ENUM('ID_CARD_PDF', 'ID_CARD_FRONT_PNG', 'ID_CARD_BACK_PNG', 'WALLET_PASS', 'EOB_INSERT') NOT NULL,
    file_name             VARCHAR(255)    NOT NULL,
    mime_type             VARCHAR(128)    NOT NULL,
    file_size_bytes       BIGINT UNSIGNED NOT NULL,
    sha256_checksum       CHAR(64)        NOT NULL,
    storage_provider      ENUM('LOCAL_FS', 'MINIO_S3', 'AWS_S3') NOT NULL DEFAULT 'LOCAL_FS',
    storage_bucket        VARCHAR(128)    NOT NULL,
    storage_key           VARCHAR(512)    NOT NULL,
    encryption_algorithm  VARCHAR(32)     NOT NULL DEFAULT 'AES-256-GCM',
    kms_key_id            VARCHAR(128)    NULL,
    version_no            INT UNSIGNED    NOT NULL DEFAULT 1,
    is_latest             BOOLEAN         NOT NULL DEFAULT TRUE,
    status                ENUM('ACTIVE', 'ARCHIVED', 'EXPIRED', 'DELETED') NOT NULL DEFAULT 'ACTIVE',
    expires_at            DATETIME(6)     NULL,
    created_at            DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at            DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_documents PRIMARY KEY (document_id),
    CONSTRAINT uq_documents_uid UNIQUE (document_uid),
    CONSTRAINT uq_documents_storage UNIQUE (storage_provider, storage_bucket, storage_key),
    CONSTRAINT fk_documents_policy FOREIGN KEY (policy_id)
        REFERENCES document_retention_policies (policy_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_documents_subscriber_latest
    ON documents (subscriber_id, document_type, is_latest, status);
CREATE INDEX idx_documents_workflow
    ON documents (workflow_id);
CREATE INDEX idx_documents_expires_at
    ON documents (status, expires_at);

CREATE TABLE document_access_logs (
    access_log_id   BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    document_id     CHAR(36)        NOT NULL,
    actor_id        VARCHAR(64)     NOT NULL,
    actor_type      ENUM('MEMBER', 'ADMIN', 'SYSTEM_SERVICE', 'PRINT_VENDOR') NOT NULL,
    action          ENUM('UPLOAD', 'VIEW', 'DOWNLOAD', 'PRESIGN_URL', 'ARCHIVE', 'DELETE') NOT NULL,
    client_ip       VARCHAR(45)     NULL,
    user_agent      VARCHAR(255)    NULL,
    correlation_id  CHAR(36)        NOT NULL,
    accessed_at     DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_document_access_logs PRIMARY KEY (access_log_id),
    CONSTRAINT fk_dal_document FOREIGN KEY (document_id)
        REFERENCES documents (document_id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_dal_document_accessed
    ON document_access_logs (document_id, accessed_at DESC);
CREATE INDEX idx_dal_actor_accessed
    ON document_access_logs (actor_id, accessed_at DESC);

CREATE TABLE outbox_events (
    id             BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    event_id       CHAR(36)        NOT NULL,
    aggregate_type VARCHAR(64)     NOT NULL,
    aggregate_id   VARCHAR(64)     NOT NULL,
    event_type     VARCHAR(128)    NOT NULL,
    topic          VARCHAR(128)    NOT NULL,
    partition_key  VARCHAR(128)    NOT NULL,
    payload        JSON            NOT NULL,
    headers        JSON            NULL,
    status         ENUM('PENDING', 'PUBLISHED', 'FAILED') NOT NULL DEFAULT 'PENDING',
    retry_count    INT UNSIGNED    NOT NULL DEFAULT 0,
    last_error     VARCHAR(512)    NULL,
    created_at     DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    published_at   DATETIME(6)     NULL,
    CONSTRAINT pk_document_outbox PRIMARY KEY (id),
    CONSTRAINT uq_document_outbox_event_id UNIQUE (event_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_document_outbox_status_created
    ON outbox_events (status, created_at);
```

---

## 9. `hc_notification_db` (Notification Service)

### ER Diagram

```mermaid
erDiagram
    NOTIFICATION_TEMPLATES ||--o{ NOTIFICATIONS : formats
    NOTIFICATIONS ||--o{ NOTIFICATION_DELIVERY_EVENTS : tracks

    NOTIFICATION_TEMPLATES {
        char(36) template_id PK
        varchar(64) template_code
        enum channel
        varchar(10) locale
        int version
        varchar(255) subject_template
        text body_template
        enum status
    }

    NOTIFICATIONS {
        char(36) notification_id PK
        varchar(128) idempotency_key UK
        char(36) workflow_id
        char(36) subscriber_id
        varchar(32) member_uid
        char(36) document_id
        char(36) template_id FK
        enum channel
        varchar(255) recipient_address
        json payload_variables
        varchar(64) provider_name
        varchar(128) provider_message_id
        enum status
        int attempt_count
        int max_attempts
        datetime(6) next_retry_at
        datetime(6) sent_at
        datetime(6) delivered_at
    }

    NOTIFICATION_DELIVERY_EVENTS {
        bigint event_id PK
        char(36) notification_id FK
        enum provider_event_type
        json raw_provider_payload
        datetime(6) occurred_at
    }

    SUPPRESSION_LIST {
        char(36) suppression_id PK
        enum channel
        varchar(255) destination_value
        enum reason
        char(36) source_notification_id
        boolean active
    }

    OUTBOX_EVENTS {
        bigint id PK
        char(36) event_id UK
        varchar(64) aggregate_type
        varchar(64) aggregate_id
        varchar(128) event_type
        varchar(128) topic
        json payload
        enum status
    }
```

### Flyway `V1__init.sql` (`hc_notification_db`)

```sql
-- Flyway V1__init.sql for hc_notification_db
-- Engine: MySQL 8.0+

CREATE TABLE notification_templates (
    template_id       CHAR(36)     NOT NULL,
    template_code     VARCHAR(64)  NOT NULL,
    channel           ENUM('EMAIL', 'SMS', 'PUSH', 'PRINT_MAIL') NOT NULL,
    locale            VARCHAR(10)  NOT NULL DEFAULT 'en-US',
    version           INT UNSIGNED NOT NULL DEFAULT 1,
    subject_template  VARCHAR(255) NULL,
    body_template     TEXT         NOT NULL,
    status            ENUM('ACTIVE', 'INACTIVE') NOT NULL DEFAULT 'ACTIVE',
    created_at        DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at        DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_notification_templates PRIMARY KEY (template_id),
    CONSTRAINT uq_nt_code_channel_loc_ver UNIQUE (template_code, channel, locale, version)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_nt_lookup
    ON notification_templates (template_code, channel, locale, status);

CREATE TABLE notifications (
    notification_id      CHAR(36)     NOT NULL,
    idempotency_key      VARCHAR(128) NOT NULL,
    workflow_id          CHAR(36)     NOT NULL,
    subscriber_id        CHAR(36)     NOT NULL,
    member_uid           VARCHAR(32)  NOT NULL,
    document_id          CHAR(36)     NULL,
    template_id          CHAR(36)     NOT NULL,
    channel              ENUM('EMAIL', 'SMS', 'PUSH', 'PRINT_MAIL') NOT NULL,
    recipient_address    VARCHAR(255) NOT NULL,
    payload_variables    JSON         NOT NULL,
    provider_name        VARCHAR(64)  NULL,
    provider_message_id  VARCHAR(128) NULL,
    status               ENUM('PENDING', 'DISPATCHED', 'DELIVERED', 'BOUNCED', 'FAILED', 'SUPPRESSED') NOT NULL DEFAULT 'PENDING',
    attempt_count        INT UNSIGNED NOT NULL DEFAULT 0,
    max_attempts         INT UNSIGNED NOT NULL DEFAULT 3,
    next_retry_at        DATETIME(6)  NULL,
    failure_reason       VARCHAR(512) NULL,
    sent_at              DATETIME(6)  NULL,
    delivered_at         DATETIME(6)  NULL,
    created_at           DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at           DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_notifications PRIMARY KEY (notification_id),
    CONSTRAINT uq_notifications_idempotency UNIQUE (idempotency_key),
    CONSTRAINT fk_notifications_template FOREIGN KEY (template_id)
        REFERENCES notification_templates (template_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_notifications_workflow
    ON notifications (workflow_id, channel);
CREATE INDEX idx_notifications_retry_queue
    ON notifications (status, next_retry_at);
CREATE INDEX idx_notifications_provider_msg
    ON notifications (provider_name, provider_message_id);
CREATE INDEX idx_notifications_subscriber
    ON notifications (subscriber_id, created_at DESC);

CREATE TABLE notification_delivery_events (
    event_id              BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    notification_id       CHAR(36)        NOT NULL,
    provider_event_type   ENUM('ACCEPTED', 'SENT', 'DELIVERED', 'OPENED', 'BOUNCED', 'COMPLAINED', 'FAILED') NOT NULL,
    raw_provider_payload  JSON            NOT NULL,
    occurred_at           DATETIME(6)     NOT NULL,
    created_at            DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_nde PRIMARY KEY (event_id),
    CONSTRAINT fk_nde_notification FOREIGN KEY (notification_id)
        REFERENCES notifications (notification_id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_nde_notification_occurred
    ON notification_delivery_events (notification_id, occurred_at DESC);

CREATE TABLE suppression_list (
    suppression_id          CHAR(36)     NOT NULL,
    channel                 ENUM('EMAIL', 'SMS', 'PRINT_MAIL') NOT NULL,
    destination_value       VARCHAR(255) NOT NULL,
    reason                  ENUM('HARD_BOUNCE', 'USER_OPTOUT', 'SPAM_COMPLAINT', 'INVALID_ADDRESS') NOT NULL,
    source_notification_id  CHAR(36)     NULL,
    active                  BOOLEAN      NOT NULL DEFAULT TRUE,
    created_at              DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at              DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_suppression_list PRIMARY KEY (suppression_id),
    CONSTRAINT uq_suppression_channel_dest UNIQUE (channel, destination_value)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_suppression_active
    ON suppression_list (channel, destination_value, active);

CREATE TABLE outbox_events (
    id             BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    event_id       CHAR(36)        NOT NULL,
    aggregate_type VARCHAR(64)     NOT NULL,
    aggregate_id   VARCHAR(64)     NOT NULL,
    event_type     VARCHAR(128)    NOT NULL,
    topic          VARCHAR(128)    NOT NULL,
    partition_key  VARCHAR(128)    NOT NULL,
    payload        JSON            NOT NULL,
    headers        JSON            NULL,
    status         ENUM('PENDING', 'PUBLISHED', 'FAILED') NOT NULL DEFAULT 'PENDING',
    retry_count    INT UNSIGNED    NOT NULL DEFAULT 0,
    last_error     VARCHAR(512)    NULL,
    created_at     DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    published_at   DATETIME(6)     NULL,
    CONSTRAINT pk_notification_outbox PRIMARY KEY (id),
    CONSTRAINT uq_notification_outbox_event_id UNIQUE (event_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE INDEX idx_notification_outbox_status_created
    ON outbox_events (status, created_at);
```
