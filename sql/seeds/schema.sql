-- Business mappings maintained in git (seeds/*.csv), fully replaced on every run.

CREATE TABLE IF NOT EXISTS seed_domain_country (
    domain TEXT PRIMARY KEY,
    country_code TEXT NOT NULL,
    note TEXT
);
