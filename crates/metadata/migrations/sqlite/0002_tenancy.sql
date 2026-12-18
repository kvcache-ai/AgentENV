-- =============================================================================
-- Teams, team API keys, and per-team limits
-- =============================================================================

CREATE TABLE teams (
    team_id          INTEGER PRIMARY KEY AUTOINCREMENT CHECK (team_id > 0),
    slug             TEXT NOT NULL UNIQUE CHECK (slug <> ''),
    name             TEXT NOT NULL CHECK (name <> ''),
    is_admin         BOOLEAN NOT NULL DEFAULT FALSE CHECK (is_admin IN (FALSE, TRUE)),
    is_banned        BOOLEAN NOT NULL DEFAULT FALSE CHECK (is_banned IN (FALSE, TRUE)),
    blocked_reason   TEXT,
    max_vcpu         BIGINT CHECK (max_vcpu > 0),
    max_ram_mb       BIGINT CHECK (max_ram_mb > 0),
    max_length_hours BIGINT CHECK (max_length_hours > 0),
    created_at       BIGINT NOT NULL,
    updated_at       BIGINT NOT NULL,
    CHECK (NOT (is_admin AND is_banned)),
    CHECK (is_banned OR blocked_reason IS NULL)
);

-- The built-in admin team (team_id = 1) owns every resource that predates tenancy.
INSERT INTO teams (team_id, slug, name, is_admin, created_at, updated_at)
VALUES (
    1,
    'admin',
    'admin',
    TRUE,
    CAST(strftime('%s', 'now') AS INTEGER) * 1000,
    CAST(strftime('%s', 'now') AS INTEGER) * 1000
);

CREATE TABLE team_api_keys (
    key_id       TEXT PRIMARY KEY NOT NULL,
    team_id      INTEGER NOT NULL REFERENCES teams(team_id),
    key_hash     TEXT NOT NULL UNIQUE CHECK (key_hash <> ''),
    name         TEXT NOT NULL,
    mask_prefix  TEXT NOT NULL,
    mask_suffix  TEXT NOT NULL,
    value_length BIGINT NOT NULL CHECK (value_length > 0),
    created_at   BIGINT NOT NULL,
    last_used_at BIGINT
);

CREATE INDEX team_api_keys_by_team ON team_api_keys (team_id);

-- =============================================================================
-- Resource ownership. `snapshots`, `volumes`, and `build_jobs` add a nullable
-- `team_id` in place and backfill existing rows to `admin` (1): SQLite cannot
-- add a `NOT NULL` column without keeping its default. Only `image_tags` is
-- rebuilt because its primary key changes to `(team_id, name, tag)`, which
-- SQLite cannot alter in place.
-- =============================================================================

ALTER TABLE snapshots
    ADD COLUMN team_id INTEGER REFERENCES teams(team_id);
UPDATE snapshots SET team_id = 1;
ALTER TABLE snapshots
    ADD COLUMN public BOOLEAN NOT NULL DEFAULT FALSE
        CHECK (public IN (FALSE, TRUE) AND (NOT public OR (source_kind = 'template' AND state = 'active')));

DROP INDEX snapshots_unique_alias;
CREATE UNIQUE INDEX snapshots_unique_team_alias ON snapshots (team_id, alias)
    WHERE alias IS NOT NULL;
-- A bare alias resolves to at most one public template.
CREATE UNIQUE INDEX snapshots_unique_public_alias ON snapshots (alias)
    WHERE public AND alias IS NOT NULL;
CREATE INDEX snapshots_team_active_order ON snapshots (
    team_id,
    source_kind,
    created_at DESC,
    snapshot_id ASC
) WHERE state = 'active';

ALTER TABLE volumes
    ADD COLUMN team_id INTEGER REFERENCES teams(team_id);
UPDATE volumes SET team_id = 1;
DROP INDEX volumes_unique_name;
CREATE UNIQUE INDEX volumes_unique_team_name ON volumes (team_id, name);

CREATE TABLE image_tags_new (
    team_id                INTEGER NOT NULL REFERENCES teams(team_id),
    name                   TEXT NOT NULL CHECK (name <> ''),
    tag                    TEXT NOT NULL CHECK (tag <> ''),
    image_digest           TEXT NOT NULL REFERENCES images(digest),
    source_manifest_digest TEXT,
    PRIMARY KEY (team_id, name, tag)
);
INSERT INTO image_tags_new (team_id, name, tag, image_digest, source_manifest_digest)
SELECT 1, name, tag, image_digest, source_manifest_digest
FROM image_tags;
DROP TABLE image_tags;
ALTER TABLE image_tags_new RENAME TO image_tags;

ALTER TABLE build_jobs
    ADD COLUMN team_id INTEGER REFERENCES teams(team_id);
UPDATE build_jobs SET team_id = 1;
