-- =============================================================================
-- Published image ownership. A team owns every image it has published, whether
-- or not one of its tags still points to it. Image content stays shared: teams
-- that publish the same content share one `images` row.
-- =============================================================================

CREATE TABLE team_images (
    team_id      INTEGER NOT NULL REFERENCES teams(team_id),
    image_digest TEXT NOT NULL REFERENCES images(digest),
    PRIMARY KEY (team_id, image_digest)
);

-- Images that predate this table belong to `admin` (1), and to every team with
-- a tag that points to them.
INSERT INTO team_images (team_id, image_digest)
SELECT 1, digest FROM images
UNION
SELECT team_id, image_digest FROM image_tags;
