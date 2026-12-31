-- P17.4 D6, D13: one row per access token. Never read by ListTokenHashes (AT-7). `project` has no
-- foreign key: a row may outlive its project until it expires. Times are Unix seconds.
CREATE TABLE access_token (
    id         TEXT   NOT NULL PRIMARY KEY,
    person     TEXT   NOT NULL,
    name       TEXT   NOT NULL,
    hash       BYTEA  NOT NULL,
    project    TEXT,
    created_at BIGINT NOT NULL,
    expires_at BIGINT NOT NULL
);

CREATE INDEX access_token_person ON access_token (person);
