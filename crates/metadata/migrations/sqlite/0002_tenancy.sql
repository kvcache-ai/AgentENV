-- =============================================================================
-- Teams, team API keys, and per-team limits
-- =============================================================================

CREATE TABLE teams (
    team_id                    INTEGER PRIMARY KEY AUTOINCREMENT CHECK (team_id > 0),
    slug                       TEXT NOT NULL UNIQUE CHECK (slug <> ''),
    name                       TEXT NOT NULL CHECK (name <> ''),
    email                      TEXT NOT NULL DEFAULT '',
    is_admin                   BOOLEAN NOT NULL DEFAULT FALSE CHECK (is_admin IN (FALSE, TRUE)),
    is_banned                  BOOLEAN NOT NULL DEFAULT FALSE CHECK (is_banned IN (FALSE, TRUE)),
    blocked_reason             TEXT,
    max_vcpu                   BIGINT CHECK (max_vcpu > 0),
    max_ram_mb                 BIGINT CHECK (max_ram_mb > 0),
    max_length_hours           BIGINT CHECK (max_length_hours > 0),
    concurrent_sandboxes       BIGINT CHECK (concurrent_sandboxes >= 0),
    concurrent_template_builds BIGINT CHECK (concurrent_template_builds > 0),
    disk_mb                    BIGINT CHECK (disk_mb > 0),
    api_team_rps_list          BIGINT CHECK (api_team_rps_list > 0),
    api_team_rps_delete        BIGINT CHECK (api_team_rps_delete > 0),
    created_at                 BIGINT NOT NULL,
    updated_at                 BIGINT NOT NULL,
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
    unixepoch() * 1000,
    unixepoch() * 1000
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
-- add a `NOT NULL` column without keeping its default, so the column stays
-- nullable here while PostgreSQL requires it. `images` is rebuilt because
-- SQLite cannot change a primary key in place.
-- =============================================================================

ALTER TABLE snapshots
    ADD COLUMN team_id INTEGER REFERENCES teams(team_id);
ALTER TABLE snapshots
    ADD COLUMN public BOOLEAN NOT NULL DEFAULT FALSE
        CHECK (public IN (FALSE, TRUE) AND (NOT public OR (source_kind = 'template' AND state = 'active')));
ALTER TABLE snapshots
    ADD COLUMN internal BOOLEAN NOT NULL DEFAULT FALSE
        CHECK (internal IN (FALSE, TRUE) AND (NOT internal OR source_kind = 'template'));
UPDATE snapshots SET team_id = 1;

DROP INDEX snapshots_unique_alias;
DROP INDEX snapshots_active_order;
-- An internal template is server-owned, such as the BuildKit builder: every
-- team's builds launch it, but it never resolves or lists for a team. Its
-- alias is unique among internal templates and does not compete with a team's.
CREATE UNIQUE INDEX snapshots_unique_team_alias ON snapshots (team_id, alias)
    WHERE alias IS NOT NULL AND NOT internal;
-- A bare alias resolves to at most one public template.
CREATE UNIQUE INDEX snapshots_unique_public_alias ON snapshots (alias)
    WHERE public AND alias IS NOT NULL AND NOT internal;
CREATE UNIQUE INDEX snapshots_unique_internal_alias ON snapshots (alias)
    WHERE internal AND alias IS NOT NULL;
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

-- A team owns the images it publishes, and `images` also holds their tags.
-- A row is one image of one team with at most one `name:tag`: an image with
-- several tags has a row for each, and teams that publish the same content
-- each have their own rows. A row's `digest` never changes; a tag moves from
-- one row to another.
CREATE TABLE images_new (
    image_id               TEXT PRIMARY KEY NOT NULL,
    team_id                INTEGER NOT NULL REFERENCES teams(team_id),
    digest                 TEXT NOT NULL CHECK (digest LIKE 'sha256:%'),
    payload_json           TEXT NOT NULL,
    name                   TEXT CHECK (name <> ''),
    tag                    TEXT CHECK (tag <> ''),
    source_manifest_digest TEXT,
    CHECK ((name IS NULL) = (tag IS NULL)),
    CHECK (name IS NOT NULL OR source_manifest_digest IS NULL)
);
-- Each existing tag becomes a row, and an image with no tag keeps one. SQLite
-- has no UUID function, so each ID is a random version 4 UUID built by hand.
INSERT INTO images_new (image_id, team_id, digest, payload_json, name, tag, source_manifest_digest)
SELECT
    lower(
        hex(randomblob(4)) || '-' || hex(randomblob(2)) || '-4' ||
        substr(hex(randomblob(2)), 2) || '-' ||
        substr('89ab', 1 + (random() & 3), 1) ||
        substr(hex(randomblob(2)), 2) || '-' || hex(randomblob(6))
    ),
    1, i.digest, i.payload_json, t.name, t.tag, t.source_manifest_digest
FROM images i
LEFT JOIN image_tags t ON t.image_digest = i.digest;

-- Drop the old tags first: they reference the old `images`.
DROP TABLE image_tags;
DROP TABLE images;
ALTER TABLE images_new RENAME TO images;
CREATE UNIQUE INDEX images_unique_team_tag ON images (team_id, name, tag)
    WHERE name IS NOT NULL;
-- An image with no tag has one row.
CREATE UNIQUE INDEX images_unique_team_untagged ON images (team_id, digest)
    WHERE name IS NULL;
CREATE INDEX images_by_digest ON images (digest, team_id);

ALTER TABLE build_jobs
    ADD COLUMN team_id INTEGER REFERENCES teams(team_id);
UPDATE build_jobs SET team_id = 1;
CREATE INDEX build_jobs_by_team ON build_jobs (team_id);
