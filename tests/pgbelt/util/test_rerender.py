"""STOPS-8387: definitions printed the destination's way, text handling."""

from pgbelt.util.rerender import _without_not_valid
from pgbelt.util.rerender import _on_table
from pgbelt.util.rerender import _TEMP_TABLE
from pgbelt.util.rerender import _view_body
from pgbelt.util.rerender import apply_renderings

PG14_VIEW = """ SELECT budget_base_values.id,
    budget_base_values.budget_id
   FROM public.budget_base_values;"""
PG18_VIEW = """ SELECT id,
    budget_id
   FROM public.budget_base_values;"""

PG14_CHECK = (
    "CHECK (((operation)::text = ANY ((ARRAY['convert'::character varying, "
    "'revert'::character varying])::text[])))"
)
PG18_CHECK = (
    "CHECK (((operation)::text = ANY (ARRAY[('convert'::character varying)::text, "
    "('revert'::character varying)::text])))"
)


def test_view_body_drops_the_semicolon_like_pg_dump():
    assert _view_body(PG14_VIEW).endswith("FROM public.budget_base_values")


def test_view_body_drops_the_lines_diff_schemas_drops():
    assert _view_body(" SELECT 1 AS a,\n\n    2 AS grant_flag\n   -- x\n;") == (
        " SELECT 1 AS a,\n    2 AS grant_flag"
    )
    assert "GRANT " not in _view_body(" SELECT 'GRANT x' AS g;")


def test_without_not_valid_drops_not_valid():
    assert _without_not_valid("CHECK ((x > 0)) NOT VALID") == "CHECK ((x > 0))"
    assert _without_not_valid("CHECK ((x > 0))") == "CHECK ((x > 0))"


def test_apply_renderings_replaces_views_and_checks():
    dump = (
        "CREATE TABLE public.conversions (\n"
        "    operation character varying,\n"
        f"    CONSTRAINT ck_operation {PG14_CHECK}\n"
        ");\n"
        "CREATE VIEW public.v_budget AS\n"
        f"{_view_body(PG14_VIEW)};\n"
        "ALTER TABLE public.other\n"
        f"    ADD CONSTRAINT ck_operation_2 {PG14_CHECK} NOT VALID;\n"
    )
    pairs = [
        (_view_body(PG14_VIEW), _view_body(PG18_VIEW)),
        (
            f"CONSTRAINT ck_operation {PG14_CHECK}",
            f"CONSTRAINT ck_operation {PG18_CHECK}",
        ),
    ]
    out = apply_renderings(dump, pairs)
    assert f"CONSTRAINT ck_operation {PG18_CHECK}\n" in out
    assert f"{_view_body(PG18_VIEW)};" in out
    # Only the named constraint is replaced.
    assert f"ck_operation_2 {PG14_CHECK} NOT VALID" in out


def test_no_pairs_no_change():
    assert apply_renderings("CREATE TABLE t ();", []) == "CREATE TABLE t ();"


def test_on_table_finds_the_table_in_index_and_trigger_definitions():
    idx = "CREATE INDEX ix ON public.t USING btree (id) WHERE (id = 1)"
    start, end = _on_table(idx, "public.t")
    assert idx[:start] == "CREATE INDEX ix" and idx[end:].startswith("USING btree")
    only = "CREATE INDEX ix ON ONLY public.t USING btree (id)"
    assert only[_on_table(only, "public.t")[1] :].startswith("USING btree")
    trg = "CREATE TRIGGER tg BEFORE UPDATE ON public.t FOR EACH ROW WHEN ((new.id = 1))"
    assert trg[_on_table(trg, "public.t")[1] :].startswith("FOR EACH ROW")
    assert _on_table(idx, "public.other") is None


def test_temp_copies_print_back_as_the_source_table():
    for printed in ("pg_temp.pgbelt_rr_0", "pg_temp_17.pgbelt_rr_12"):
        assert _TEMP_TABLE.sub("public.t", f"ON {printed} USING") == "ON public.t USING"
