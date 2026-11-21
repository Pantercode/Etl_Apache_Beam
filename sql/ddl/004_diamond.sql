-- Camada diamond: produtos de dados com regra de negócio aplicada, prontos para
-- dashboard, API ou o assistente RAG. Cada tabela tem dono de regra claro e é
-- reconstruída a partir da gold, nunca da silver.

CREATE TABLE IF NOT EXISTS diamond.platform_hourly_kpi (
    date_key             INTEGER NOT NULL,
    hour_of_day          TINYINT NOT NULL,
    total_events         BIGINT NOT NULL,
    distinct_actors      BIGINT NOT NULL,
    distinct_repos       BIGINT NOT NULL,
    events_per_actor     DOUBLE NOT NULL,
    bot_event_share      DOUBLE NOT NULL,   -- 0..1
    push_events          BIGINT NOT NULL,
    commits_pushed       BIGINT NOT NULL,
    prs_opened           BIGINT NOT NULL,
    prs_merged           BIGINT NOT NULL,
    pr_merge_rate        DOUBLE,            -- merged / closed
    new_repositories     BIGINT NOT NULL,
    stars_given          BIGINT NOT NULL,
    PRIMARY KEY (date_key, hour_of_day)
);

CREATE TABLE IF NOT EXISTS diamond.repo_daily_scorecard (
    date_key              INTEGER NOT NULL,
    repo_id               BIGINT NOT NULL,
    repo_name             VARCHAR,
    language              VARCHAR,
    total_events          BIGINT NOT NULL,
    commits               BIGINT NOT NULL,
    prs_opened            BIGINT NOT NULL,
    prs_merged            BIGINT NOT NULL,
    issues_opened         BIGINT NOT NULL,
    stars                 BIGINT NOT NULL,
    forks                 BIGINT NOT NULL,
    human_contributors    BIGINT NOT NULL,
    engagement_score      DOUBLE NOT NULL,
    rank_in_day           INTEGER NOT NULL,
    PRIMARY KEY (date_key, repo_id)
);

CREATE TABLE IF NOT EXISTS diamond.language_hourly_trend (
    date_key            INTEGER NOT NULL,
    hour_of_day         TINYINT NOT NULL,
    language            VARCHAR NOT NULL,
    active_repos        BIGINT NOT NULL,
    active_contributors BIGINT NOT NULL,
    prs_opened          BIGINT NOT NULL,
    prs_merged          BIGINT NOT NULL,
    lines_added         BIGINT NOT NULL,
    lines_removed       BIGINT NOT NULL,
    share_of_pr_events  DOUBLE NOT NULL,
    PRIMARY KEY (date_key, hour_of_day, language)
);

CREATE TABLE IF NOT EXISTS diamond.contributor_profile (
    actor_id             BIGINT PRIMARY KEY,
    login                VARCHAR,
    actor_kind           VARCHAR,
    first_seen_at        TIMESTAMP,
    last_seen_at         TIMESTAMP,
    active_hours         BIGINT,
    total_events         BIGINT,
    repos_touched        BIGINT,
    commits_pushed       BIGINT,
    prs_opened           BIGINT,
    prs_merged           BIGINT,
    main_event_type      VARCHAR,
    main_language        VARCHAR,
    contributor_segment  VARCHAR,          -- automacao | core | regular | casual
    refreshed_at         TIMESTAMP
);
