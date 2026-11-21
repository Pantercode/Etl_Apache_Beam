"""Schemas explícitos dos blocos JSON da bronze.

Inferir schema de JSON em produção é pedir para quebrar no dia em que o GitHub
adicionar um campo. Aqui declaramos apenas o que a silver consome; o resto
continua disponível na bronze.
"""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)


def _s(*fields):
    return StructType([StructField(name, dtype) for name, dtype in fields])


ACTOR = _s(
    ("id", LongType()),
    ("login", StringType()),
    ("display_login", StringType()),
    ("avatar_url", StringType()),
)

REPO = _s(("id", LongType()), ("name", StringType()))

ORG = _s(("id", LongType()), ("login", StringType()))

USER_REF = _s(("id", LongType()), ("login", StringType()), ("type", StringType()))

REPO_META = _s(
    ("id", LongType()),
    ("full_name", StringType()),
    ("owner", _s(("login", StringType()), ("type", StringType()))),
    ("description", StringType()),
    ("fork", BooleanType()),
    ("language", StringType()),
    ("default_branch", StringType()),
    ("stargazers_count", IntegerType()),
    ("forks_count", IntegerType()),
    ("open_issues_count", IntegerType()),
    ("license", _s(("key", StringType()))),
    ("topics", ArrayType(StringType())),
    ("created_at", StringType()),
    ("pushed_at", StringType()),
)

PUSH_PAYLOAD = _s(
    ("push_id", LongType()),
    ("size", IntegerType()),
    ("distinct_size", IntegerType()),
    ("ref", StringType()),
    ("head", StringType()),
    ("before", StringType()),
    (
        "commits",
        ArrayType(
            _s(
                ("sha", StringType()),
                ("author", _s(("email", StringType()), ("name", StringType()))),
                ("message", StringType()),
                ("distinct", BooleanType()),
            )
        ),
    ),
)

PULL_REQUEST_PAYLOAD = _s(
    ("action", StringType()),
    ("number", IntegerType()),
    (
        "pull_request",
        _s(
            ("id", LongType()),
            ("number", IntegerType()),
            ("state", StringType()),
            ("title", StringType()),
            ("user", USER_REF),
            ("author_association", StringType()),
            ("draft", BooleanType()),
            ("merged", BooleanType()),
            ("commits", IntegerType()),
            ("additions", IntegerType()),
            ("deletions", IntegerType()),
            ("changed_files", IntegerType()),
            ("comments", IntegerType()),
            ("review_comments", IntegerType()),
            ("created_at", StringType()),
            ("closed_at", StringType()),
            ("merged_at", StringType()),
            ("base", _s(("ref", StringType()), ("repo", REPO_META))),
            ("head", _s(("ref", StringType()), ("repo", REPO_META))),
        ),
    ),
)

ISSUES_PAYLOAD = _s(
    ("action", StringType()),
    (
        "issue",
        _s(
            ("id", LongType()),
            ("number", IntegerType()),
            ("title", StringType()),
            ("state", StringType()),
            ("state_reason", StringType()),
            ("comments", IntegerType()),
            ("user", USER_REF),
            ("author_association", StringType()),
            ("labels", ArrayType(_s(("name", StringType())))),
            ("created_at", StringType()),
            ("closed_at", StringType()),
        ),
    ),
)

FORK_PAYLOAD = _s(("forkee", REPO_META))
