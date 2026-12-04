"""STOPS-8393: argument names that are keywords on the target get quoted."""

from pgbelt.util.dump import quote_keyword_arguments

K = {"json"}
BODY = "    LANGUAGE sql IMMUTABLE STRICT\n    AS $$ SELECT COALESCE(json_each(json)::text, '{}')::json $$;"


def _quote(head: str) -> tuple[str, list[str]]:
    return quote_keyword_arguments(f"\n{head}\n{BODY}\n", K)


def test_bimcheck_function():
    out, quoted = _quote(
        "CREATE FUNCTION public.json_object_delete_keys(json json, VARIADIC "
        "keys_to_delete text[]) RETURNS json"
    )
    assert quoted == ["json"]
    assert (
        'CREATE FUNCTION public.json_object_delete_keys("json" json, VARIADIC '
        "keys_to_delete text[]) RETURNS json"
    ) in out
    # The body is left exactly as it was.
    assert out.endswith(BODY + "\n")


def test_modes_defaults_and_types_with_commas():
    out, quoted = _quote(
        'CREATE FUNCTION public.h(IN json json DEFAULT \'{"a": 1, "b": 2}\'::json, '
        "OUT n numeric(12,2)) RETURNS record"
    )
    assert quoted == ["json"]
    assert (
        'public.h(IN "json" json DEFAULT \'{"a": 1, "b": 2}\'::json, '
        "OUT n numeric(12,2))"
    ) in out


def test_variadic_procedure():
    out, quoted = _quote("CREATE PROCEDURE public.p(VARIADIC json json[])")
    assert quoted == ["json"] and 'public.p(VARIADIC "json" json[])' in out


def test_an_unnamed_argument_of_that_type_is_left_alone():
    statement = f"CREATE FUNCTION public.g(json) RETURNS integer\n{BODY}"
    assert quote_keyword_arguments(statement, K) == (statement, [])


def test_already_quoted_and_other_names_are_left_alone():
    for head in (
        'CREATE FUNCTION public.i("json" json) RETURNS integer',
        "CREATE FUNCTION public.j(payload json) RETURNS integer",
    ):
        statement = f"{head}\n{BODY}"
        assert quote_keyword_arguments(statement, K) == (statement, [])


def test_other_statements_and_bodies_are_left_alone():
    for statement in (
        "CREATE TABLE public.t (json json);",
        "COMMENT ON FUNCTION public.f(json json) IS 'x';",
        "CREATE VIEW public.v AS\n SELECT 1;\nCREATE FUNCTION public.f(json json)",
    ):
        assert quote_keyword_arguments(statement, K) == (statement, [])


def test_no_keywords_changes_nothing():
    statement = f"CREATE FUNCTION public.f(json json) RETURNS json\n{BODY}"
    assert quote_keyword_arguments(statement, set()) == (statement, [])
