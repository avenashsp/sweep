-- FE release 2026.11b - bcs.publishedindex.description is renamed; the S3 column DESCRIPTION loads into the new name.
-- sweep:rename-column bcs.publishedindex.description -> index_description
ALTER TABLE bcs.publishedindex RENAME COLUMN description TO index_description;
