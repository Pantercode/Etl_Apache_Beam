-- Modelo dimensional da camada gold.
--
-- Convenções:
--   *_sk        chave substituta (surrogate key). -1 = membro desconhecido.
--   *_id        chave natural vinda do GitHub.
--   valid_from  início da vigência da versão (inclusivo, horário do evento, UTC)
--   valid_to    fim da vigência (exclusivo). Versão aberta usa 9999-12-31.
--   row_hash    md5 dos atributos rastreados; muda o hash, nasce uma versão.

CREATE TABLE IF NOT EXISTS gold.dim_date (
    date_key      INTEGER PRIMARY KEY,   -- AAAAMMDD
    full_date     DATE NOT NULL,
    year          SMALLINT NOT NULL,
    quarter       TINYINT NOT NULL,
    month         TINYINT NOT NULL,
    month_name    VARCHAR NOT NULL,
    day           TINYINT NOT NULL,
    iso_week      TINYINT NOT NULL,
    day_of_week   TINYINT NOT NULL,      -- 1 = segunda ... 7 = domingo (ISO)
    day_name      VARCHAR NOT NULL,
    is_weekend    BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS gold.dim_event_type (
    event_type_key SMALLINT PRIMARY KEY,
    event_type     VARCHAR NOT NULL UNIQUE,
    event_family   VARCHAR NOT NULL,     -- codigo | colaboracao | comunidade | repositorio
    description    VARCHAR NOT NULL
);

INSERT OR IGNORE INTO gold.dim_event_type VALUES
    (-1, 'Unknown',                       'desconhecido', 'Tipo de evento não catalogado'),
    ( 1, 'PushEvent',                     'codigo',       'Push de um ou mais commits para um branch'),
    ( 2, 'CreateEvent',                   'repositorio',  'Criação de repositório, branch ou tag'),
    ( 3, 'DeleteEvent',                   'repositorio',  'Remoção de branch ou tag'),
    ( 4, 'PullRequestEvent',              'colaboracao',  'Abertura, fechamento, merge ou edição de pull request'),
    ( 5, 'PullRequestReviewEvent',        'colaboracao',  'Revisão submetida em pull request'),
    ( 6, 'PullRequestReviewCommentEvent', 'colaboracao',  'Comentário em linha durante revisão de pull request'),
    ( 7, 'IssuesEvent',                   'colaboracao',  'Abertura, fechamento ou edição de issue'),
    ( 8, 'IssueCommentEvent',             'colaboracao',  'Comentário em issue ou pull request'),
    ( 9, 'CommitCommentEvent',            'colaboracao',  'Comentário em commit'),
    (10, 'WatchEvent',                    'comunidade',   'Usuário marcou o repositório com estrela'),
    (11, 'ForkEvent',                     'comunidade',   'Fork do repositório'),
    (12, 'ReleaseEvent',                  'repositorio',  'Publicação de release'),
    (13, 'PublicEvent',                   'repositorio',  'Repositório privado tornado público'),
    (14, 'MemberEvent',                   'comunidade',   'Colaborador adicionado ao repositório'),
    (15, 'GollumEvent',                   'colaboracao',  'Criação ou edição de página da wiki'),
    (16, 'DiscussionEvent',               'comunidade',   'Atividade em GitHub Discussions'),
    (17, 'SponsorshipEvent',              'comunidade',   'Patrocínio via GitHub Sponsors');

-- SCD2 de usuários/bots. Atributos rastreados: login, display_login, avatar_url.
--
-- A dimensão é derivada de gold.actor_observation (1 linha por ator por lote).
-- Guardar a observação, e não só a versão, é o que permite carregar um lote
-- atrasado no meio do histórico: a linha do tempo da entidade é recalculada a
-- partir das observações, sem reprocessar os lotes que já rodaram.
CREATE TABLE IF NOT EXISTS gold.actor_observation (
    actor_id       BIGINT NOT NULL,
    batch_id       VARCHAR NOT NULL,
    first_seen_at  TIMESTAMP NOT NULL,     -- primeiro evento do ator no lote
    login          VARCHAR,
    display_login  VARCHAR,
    avatar_url     VARCHAR,
    actor_kind     VARCHAR NOT NULL,
    row_hash       VARCHAR NOT NULL,
    PRIMARY KEY (actor_id, batch_id)
);

CREATE SEQUENCE IF NOT EXISTS gold.seq_actor_sk START 1;

CREATE TABLE IF NOT EXISTS gold.dim_actor (
    actor_sk          BIGINT PRIMARY KEY DEFAULT nextval('gold.seq_actor_sk'),
    actor_id          BIGINT NOT NULL,
    login             VARCHAR,
    display_login     VARCHAR,
    avatar_url        VARCHAR,
    actor_kind        VARCHAR NOT NULL,    -- humano | bot
    row_hash          VARCHAR NOT NULL,
    valid_from        TIMESTAMP NOT NULL,
    valid_to          TIMESTAMP NOT NULL,
    is_current        BOOLEAN NOT NULL,
    inserted_batch_id VARCHAR               -- lote cuja observação abriu a versão
);

INSERT INTO gold.dim_actor
SELECT -1, -1, 'desconhecido', 'desconhecido', NULL, 'humano', 'n/a',
       TIMESTAMP '1970-01-01', TIMESTAMP '9999-12-31', true, NULL
WHERE NOT EXISTS (SELECT 1 FROM gold.dim_actor WHERE actor_sk = -1);

-- SCD2 de repositórios. Atributos rastreados: nome (renomeações), dono,
-- linguagem, descrição, branch padrão, fork e licença. Contadores voláteis
-- (estrelas, forks) não versionam: vão para o fato/diamond como medida.
--
-- Observação por lote. Os atributos completos só existem quando o lote viu o
-- repo em um PR ou fork (has_metadata); nos demais ficam nulos aqui e são
-- herdados da última observação com metadado na hora de montar as versões.
CREATE TABLE IF NOT EXISTS gold.repo_observation (
    repo_id        BIGINT NOT NULL,
    batch_id       VARCHAR NOT NULL,
    first_seen_at  TIMESTAMP NOT NULL,
    repo_name      VARCHAR,
    owner_login    VARCHAR,
    has_metadata   BOOLEAN NOT NULL,
    language       VARCHAR,
    description    VARCHAR,
    default_branch VARCHAR,
    is_fork        BOOLEAN,
    license_key    VARCHAR,
    PRIMARY KEY (repo_id, batch_id)
);

CREATE SEQUENCE IF NOT EXISTS gold.seq_repo_sk START 1;

CREATE TABLE IF NOT EXISTS gold.dim_repo (
    repo_sk           BIGINT PRIMARY KEY DEFAULT nextval('gold.seq_repo_sk'),
    repo_id           BIGINT NOT NULL,
    repo_name         VARCHAR,
    owner_login       VARCHAR,
    language          VARCHAR,
    description       VARCHAR,
    default_branch    VARCHAR,
    is_fork           BOOLEAN,
    license_key       VARCHAR,
    has_metadata      BOOLEAN NOT NULL,    -- false = só conhecemos o nome (sem PR/fork observado)
    row_hash          VARCHAR NOT NULL,
    valid_from        TIMESTAMP NOT NULL,
    valid_to          TIMESTAMP NOT NULL,
    is_current        BOOLEAN NOT NULL,
    inserted_batch_id VARCHAR
);

INSERT INTO gold.dim_repo
SELECT -1, -1, 'desconhecido', 'desconhecido', NULL, NULL, NULL, NULL, NULL, false, 'n/a',
       TIMESTAMP '1970-01-01', TIMESTAMP '9999-12-31', true, NULL
WHERE NOT EXISTS (SELECT 1 FROM gold.dim_repo WHERE repo_sk = -1);

-- Fato de evento: grão = 1 evento do GitHub.
CREATE TABLE IF NOT EXISTS gold.fact_event (
    event_id        BIGINT PRIMARY KEY,
    date_key        INTEGER NOT NULL,
    hour_of_day     TINYINT NOT NULL,
    created_at      TIMESTAMP NOT NULL,
    event_type_key  SMALLINT NOT NULL,
    actor_sk        BIGINT NOT NULL,
    repo_sk         BIGINT NOT NULL,
    actor_id        BIGINT NOT NULL,   -- chave natural mantida para re-apontar o fato
    repo_id         BIGINT NOT NULL,   -- quando um lote atrasado muda a linha do tempo
    org_id          BIGINT,
    payload_action  VARCHAR,
    ref_type        VARCHAR,
    is_public       BOOLEAN,
    batch_id        VARCHAR NOT NULL
);

-- Fato de push: grão = 1 PushEvent, com medidas de commits agregadas.
CREATE TABLE IF NOT EXISTS gold.fact_push (
    event_id              BIGINT PRIMARY KEY,
    date_key              INTEGER NOT NULL,
    hour_of_day           TINYINT NOT NULL,
    created_at            TIMESTAMP NOT NULL,
    actor_sk              BIGINT NOT NULL,
    repo_sk               BIGINT NOT NULL,
    push_id               BIGINT,
    branch                VARCHAR,
    is_default_branch     BOOLEAN,
    commit_count          INTEGER NOT NULL,
    distinct_commit_count INTEGER NOT NULL,
    distinct_authors      INTEGER NOT NULL,
    batch_id              VARCHAR NOT NULL
);

-- Fato de pull request: grão = 1 ação sobre um PR (opened, closed, reopened...).
CREATE TABLE IF NOT EXISTS gold.fact_pull_request (
    event_id         BIGINT PRIMARY KEY,
    date_key         INTEGER NOT NULL,
    hour_of_day      TINYINT NOT NULL,
    created_at       TIMESTAMP NOT NULL,
    actor_sk         BIGINT NOT NULL,
    repo_sk          BIGINT NOT NULL,
    pr_id            BIGINT,
    pr_number        INTEGER,
    action           VARCHAR,
    is_merged        BOOLEAN,
    is_draft         BOOLEAN,
    commits          INTEGER,
    additions        INTEGER,
    deletions        INTEGER,
    changed_files    INTEGER,
    hours_to_close   DOUBLE,           -- só quando a ação fecha o PR
    batch_id         VARCHAR NOT NULL
);
