-- Funções reutilizáveis (macros) usadas pelas procedures.
-- São recriadas a cada migração, então podem ser alteradas livremente.

-- Hash estável de uma lista de atributos para detecção de mudança no SCD2.
-- NULL vira um marcador explícito para que NULL -> 'x' também conte como mudança.
CREATE OR REPLACE MACRO etl.fn_row_hash(attrs) AS
    md5(array_to_string(list_transform(attrs, lambda x: coalesce(x::VARCHAR, '<null>')), '|'));

CREATE OR REPLACE MACRO gold.fn_date_key(ts) AS
    CAST(strftime(ts, '%Y%m%d') AS INTEGER);

-- Contas de automação: sufixo [bot] (GitHub Apps) e alguns bots clássicos que
-- não seguem o padrão.
CREATE OR REPLACE MACRO gold.fn_actor_kind(login) AS
    CASE
        WHEN login IS NULL THEN 'humano'
        WHEN lower(login) LIKE '%[bot]' THEN 'bot'
        WHEN lower(login) IN ('dependabot', 'renovate', 'github-actions', 'greenkeeper', 'snyk-bot',
                              'pre-commit-ci', 'codecov', 'mergify', 'imgbot', 'allcontributors')
            THEN 'bot'
        WHEN regexp_matches(lower(login), '(^|-)bot$') THEN 'bot'
        ELSE 'humano'
    END;

CREATE OR REPLACE MACRO etl.fn_safe_div(num, den) AS
    CASE WHEN den IS NULL OR den = 0 THEN NULL ELSE num::DOUBLE / den END;

-- Data aberta das versões correntes no SCD2.
CREATE OR REPLACE MACRO etl.fn_high_date() AS TIMESTAMP '9999-12-31 00:00:00';

-- Pontuação de engajamento diária de um repositório. Pesos favorecem
-- colaboração concluída (merge) e atração de comunidade (estrela/fork) sobre
-- volume bruto de commits, que é facilmente inflado por automação.
CREATE OR REPLACE MACRO diamond.fn_engagement_score(commits, prs_opened, prs_merged, issues_opened,
                                                     stars, forks, contributors) AS
    round(
          ln(1 + commits) * 1.0
        + prs_opened     * 2.0
        + prs_merged     * 4.0
        + issues_opened  * 1.5
        + stars          * 3.0
        + forks          * 3.5
        + contributors   * 2.5
    , 3);
