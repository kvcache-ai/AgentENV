ALTER TABLE volumes ADD COLUMN filesystem TEXT NOT NULL DEFAULT 'ext4' CHECK (filesystem IN ('ext4', 'ntfs'));
ALTER TABLE volumes ADD COLUMN clean_detach_json TEXT;
