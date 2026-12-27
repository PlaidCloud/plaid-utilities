# coding=utf-8

"""Unit tests for the frame_join_multi config validator.

Most of the heavy lifting is in the JSON fixture file shipped via package_data; each fixture
declares whether it's valid or its expected `_expected_reason` token. This file:
  (a) Loads fixtures and runs them through validate_frame_join_multi_config.
  (b) Adds targeted tests for size caps, edge cases, and the dialect parameter.
"""

import copy
import importlib.resources
import inspect
import json
import re
import unittest
from unittest import mock

from plaidcloud.rpc.type_conversion import DTYPES
from plaidcloud.utilities import frame_join_multi_validator as fjmv
from plaidcloud.utilities.frame_join_multi_validator import (
    _REASONS,
    JoinMultiValidationError,
    JOIN_TYPES,
    MAX_CONFIG_BYTES,
    MAX_IN_VALUE_BYTES,
    MAX_IN_VALUES,
    MAX_PATTERN_LEN,
    MAX_SOURCES,
    OPERATORS,
    RESERVED_ALIASES,
    validate_frame_join_multi_config,
)


def _load_fixtures():
    files = importlib.resources.files('plaidcloud.utilities.test_fixtures')
    with files.joinpath('frame_join_multi_config_fixtures.json').open() as f:
        return json.load(f)


FIXTURES = _load_fixtures()


def _strip_meta(cfg):
    """Fixtures carry _doc / _expected_reason / _dialect metadata; the validator should ignore."""
    out = {k: v for k, v in cfg.items() if not k.startswith('_')}
    return out


class TestFixtures(unittest.TestCase):
    """Fixture-driven: each `valid_*` fixture must pass; each `invalid_*` must raise the
    documented reason token."""

    def test_valid_fixtures_pass(self):
        for name, fixture in FIXTURES.items():
            if name.startswith('_'):
                continue
            if not name.startswith('valid_'):
                continue
            with self.subTest(fixture=name):
                cfg = _strip_meta(fixture)
                validate_frame_join_multi_config(cfg)

    def test_invalid_fixtures_raise_expected_reason(self):
        for name, fixture in FIXTURES.items():
            if not name.startswith('invalid_'):
                continue
            with self.subTest(fixture=name):
                cfg = _strip_meta(fixture)
                dialect = fixture.get('_dialect')
                expected = fixture['_expected_reason']
                # Some fixtures need a synth step to construct over-cap values that would
                # bloat the JSON otherwise.
                synth = fixture.get('_runtime_synth')
                if synth == 'having_oversize':
                    cfg['having'] = 'result.id > 0 and ' * 300  # ~6000 chars > 4096 cap
                with self.assertRaises(JoinMultiValidationError) as ctx:
                    validate_frame_join_multi_config(cfg, dialect=dialect)
                self.assertEqual(ctx.exception.reason, expected,
                                 f"fixture {name}: expected reason {expected!r}, got {ctx.exception.reason!r}")


class TestShapeCaps(unittest.TestCase):
    """Validator must short-circuit on shape caps before per-field validation, to bound CPU."""

    def _minimal_valid(self):
        return copy.deepcopy(FIXTURES['valid_two_source_inner'])

    def test_config_not_dict_rejected(self):
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config("not a dict")
        self.assertEqual(ctx.exception.reason, 'config_not_dict')

    def test_config_too_large_rejected(self):
        cfg = self._minimal_valid()
        # Inflate source_columns on source[0] while keeping the required 'id' and 'customer_id'
        # columns intact (so the edge condition still resolves). Pad with extra columns whose
        # long ids push JSON over 256 KiB.
        cfg['sources'][0]['source_columns'] = (
            cfg['sources'][0]['source_columns']
            + [{'id': f'pad_col_{i:06d}_' + 'x' * 100} for i in range(2500)]
        )
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        self.assertEqual(ctx.exception.reason, 'config_too_large')

    def test_sources_count_over_max(self):
        cfg = _strip_meta(FIXTURES['valid_two_source_inner'])
        cfg = copy.deepcopy(cfg)
        # Inflate sources past MAX_SOURCES
        cfg['sources'] = [
            {'alias': f'a{i}', 'source': f'tabT{i:03d}', 'source_columns': [{'id': 'id'}]}
            for i in range(MAX_SOURCES + 1)
        ]
        cfg['edges'] = []  # Will fail count check, but sources cap fires first
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        self.assertEqual(ctx.exception.reason, 'sources_count_out_of_range')


class TestAliasRules(unittest.TestCase):

    def _base(self):
        return copy.deepcopy(_strip_meta(FIXTURES['valid_two_source_inner']))

    def test_alias_too_long_rejected(self):
        cfg = self._base()
        cfg['sources'][0]['alias'] = 'a' * 64  # 64 chars; max is 63
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        self.assertEqual(ctx.exception.reason, 'alias_invalid')

    def test_alias_starts_with_digit_rejected(self):
        cfg = self._base()
        cfg['sources'][0]['alias'] = '1sales'
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        self.assertEqual(ctx.exception.reason, 'alias_invalid')

    def test_alias_with_newline_rejected(self):
        """fullmatch + no MULTILINE flag rejects newlines."""
        cfg = self._base()
        cfg['sources'][0]['alias'] = 'sales\n'
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        self.assertEqual(ctx.exception.reason, 'alias_invalid')

    def test_alias_case_insensitive_duplicate_rejected(self):
        cfg = self._base()
        cfg['sources'][0]['alias'] = 'Sales'
        cfg['sources'][1]['alias'] = 'SALES'
        cfg['edges'][0]['from_alias'] = 'Sales'
        cfg['edges'][0]['to_alias'] = 'SALES'
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        self.assertEqual(ctx.exception.reason, 'alias_duplicate')

    def test_every_reserved_alias_rejected(self):
        for word in RESERVED_ALIASES:
            cfg = self._base()
            cfg['sources'][0]['alias'] = word
            cfg['edges'][0]['from_alias'] = word
            cfg['edges'][0]['conditions'][0]['left_expr'] = f'{word}.customer_id'
            with self.subTest(word=word):
                with self.assertRaises(JoinMultiValidationError) as ctx:
                    validate_frame_join_multi_config(cfg)
                self.assertEqual(ctx.exception.reason, 'alias_reserved')

    def test_positional_table_alias_rejected(self):
        # `table1`/`table2`/... are positional names the executor exposes in the expression
        # namespace; an alias matching one would be silently shadowed (an expression `table1.col`
        # would read the first source, not this alias). Reject them.
        for word in ('table1', 'table2', 'TABLE1', 'table42'):
            cfg = self._base()
            cfg['sources'][0]['alias'] = word
            cfg['edges'][0]['from_alias'] = word
            cfg['edges'][0]['conditions'][0]['left_expr'] = f'{word}.customer_id'
            with self.subTest(word=word):
                with self.assertRaises(JoinMultiValidationError) as ctx:
                    validate_frame_join_multi_config(cfg)
                self.assertEqual(ctx.exception.reason, 'alias_reserved')


class TestSourceField(unittest.TestCase):
    """source is a table REFERENCE, i.e. whatever transform_handler.get_frame() resolves: the
    canonical analyzetable_<uuid> id, a table name, a project path, or any of those carrying
    {variable} tokens. Only references that cannot resolve under ANY variable values are
    rejected here — existence is get_frame()'s job at execute time."""

    def _base(self):
        return copy.deepcopy(_strip_meta(FIXTURES['valid_two_source_inner']))

    def _accepts(self, source):
        cfg = self._base()
        cfg['sources'][0]['source'] = source
        validate_frame_join_multi_config(cfg)  # no raise

    def _rejects(self, source):
        cfg = self._base()
        cfg['sources'][0]['source'] = source
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        self.assertEqual(ctx.exception.reason, 'source_not_table_id')

    def test_canonical_analyzetable_source_accepted(self):
        # The canonical analyzetable_<uuid> id that table_find/table_upsert return — and that
        # frame_extract/frame_join_inner|outer already accept.
        self._accepts('analyzetable_53867b49-c8d9-4ceb-8272-79017344b3bb')

    def test_bare_name_accepted(self):
        self._accepts('FACT_GL')
        self._accepts('Monthly Close 2026')

    def test_path_style_source_accepted(self):
        # get_frame() routes a reference containing '/' to lookup_by_full_path, exactly as it
        # does for every other step. Previously rejected outright.
        self._accepts('/03 Results/FACT_GL')
        self._accepts('folder/path/to/table')

    def test_variable_tokens_accepted(self):
        # apply_variables() substitutes these at execute time. This is not a new capability:
        # the variables are the caller's own project/workflow variables, the same ones
        # frame_extract has always resolved, and apply_variables runs strict — a field_name
        # that isn't a plain defined variable (e.g. `{x.__class__}`) fails its undefined-key
        # check before str.format ever sees it, so attribute traversal is not reachable.
        self._accepts('FACT_GL_{year}')
        self._accepts('/03 Results/{scenario}/FACT_GL')
        self._accepts('{table_name}')

    def test_unbalanced_braces_rejected(self):
        # These raise inside apply_variables' Formatter().parse at execute time; rejecting at
        # save turns a mid-run crash into a message on the step form.
        self._rejects('FACT_{year')
        self._rejects('FACT_year}')

    def test_empty_or_whitespace_rejected(self):
        self._rejects('')
        self._rejects('   ')

    def test_non_string_rejected(self):
        self._rejects(None)
        self._rejects(42)
        self._rejects(['analyzetable_x'])

    def test_control_characters_rejected(self):
        self._rejects('FACT\nGL')
        self._rejects('FACT\x00GL')

    def test_absurd_length_rejected(self):
        self._rejects('x' * 513)


class TestConditionShapes(unittest.TestCase):

    def _three_source(self):
        return copy.deepcopy(_strip_meta(FIXTURES['valid_three_source_tree']))

    def test_unknown_operator_rejected(self):
        cfg = self._three_source()
        cfg['edges'][0]['conditions'][0]['operator'] = 'NEAR'
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        self.assertEqual(ctx.exception.reason, 'operator_invalid')

    def test_unknown_left_expr_column_rejected(self):
        cfg = self._three_source()
        cfg['edges'][0]['conditions'][0]['left_expr'] = 'sales.nonexistent_col'
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        self.assertEqual(ctx.exception.reason, 'left_expr_column_unknown')

    def test_pattern_too_long_rejected(self):
        cfg = self._three_source()
        cfg['edges'][0]['conditions'][0] = {
            'left_expr': 'sales.customer_id',
            'operator': 'LIKE',
            'pattern': 'x' * (MAX_PATTERN_LEN + 1),
        }
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        self.assertEqual(ctx.exception.reason, 'pattern_too_long')

    def test_in_values_count_zero_rejected(self):
        cfg = self._three_source()
        cfg['edges'][0]['conditions'][0] = {
            'left_expr': 'sales.customer_id',
            'operator': 'IN',
            'in_values': [],
        }
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        self.assertEqual(ctx.exception.reason, 'in_values_count_out_of_range')

    def test_in_values_element_too_large(self):
        cfg = self._three_source()
        cfg['edges'][0]['conditions'][0] = {
            'left_expr': 'sales.customer_id',
            'operator': 'IN',
            'in_values': ['x' * (MAX_IN_VALUE_BYTES + 100)],
        }
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        self.assertEqual(ctx.exception.reason, 'in_value_too_large')

    def test_in_values_non_primitive(self):
        cfg = self._three_source()
        cfg['edges'][0]['conditions'][0] = {
            'left_expr': 'sales.customer_id',
            'operator': 'IN',
            'in_values': [{'nested': 'dict'}],
        }
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        self.assertEqual(ctx.exception.reason, 'in_value_not_primitive')

    def test_between_with_column_bounds(self):
        cfg = self._three_source()
        cfg['edges'][0]['conditions'][0] = {
            'left_expr': 'sales.customer_id',
            'operator': 'BETWEEN',
            'between_low': 'cust.id',
            'right_expr': 'cust.id',
        }
        validate_frame_join_multi_config(cfg)  # no raise


class TestDialectGating(unittest.TestCase):

    def test_full_outer_passes_when_no_dialect_specified(self):
        """Save-time hook has no dialect; FULL OUTER passes there. Executor catches it."""
        cfg = _strip_meta(FIXTURES['invalid_full_outer_on_databend'])
        validate_frame_join_multi_config(cfg, dialect=None)  # no raise

    def test_full_outer_passes_on_starrocks(self):
        cfg = _strip_meta(FIXTURES['invalid_full_outer_on_databend'])
        validate_frame_join_multi_config(cfg, dialect='starrocks')  # no raise

    def test_full_outer_rejected_on_databend(self):
        cfg = _strip_meta(FIXTURES['invalid_full_outer_on_databend'])
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg, dialect='databend')
        self.assertEqual(ctx.exception.reason, 'full_outer_unsupported_on_dialect')


class TestErrorShape(unittest.TestCase):

    def test_error_carries_field_locator(self):
        cfg = copy.deepcopy(_strip_meta(FIXTURES['valid_two_source_inner']))
        cfg['sources'][0]['alias'] = '1bad'
        try:
            validate_frame_join_multi_config(cfg)
            self.fail('expected JoinMultiValidationError')
        except JoinMultiValidationError as e:
            self.assertEqual(e.code, 'JOIN_VALIDATION')
            self.assertEqual(e.field, 'sources[0].alias')
            self.assertEqual(e.reason, 'alias_invalid')


class TestOperatorEnum(unittest.TestCase):
    """The closed enum is the security contract — anything outside is rejected."""

    def test_no_expr_operator(self):
        self.assertNotIn('expr', OPERATORS)

    def test_no_regexp(self):
        self.assertNotIn('REGEXP', OPERATORS)

    def test_no_null_safe_equality(self):
        self.assertNotIn('<=>', OPERATORS)

    def test_join_types_are_exactly_four(self):
        self.assertEqual(JOIN_TYPES, frozenset({'inner', 'left', 'full', 'cross'}))


class TestRound11ContractGaps(unittest.TestCase):
    """Round-11 found that the validator didn't enforce fields the executor consumes.
    Each test below exercises one of the new validator rules."""

    def _base(self):
        return copy.deepcopy(_strip_meta(FIXTURES['valid_two_source_inner']))

    def test_target_frame_required(self):
        cfg = self._base()
        del cfg['target_frame']
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        self.assertEqual(ctx.exception.reason, 'target_frame_invalid')

    def test_target_frame_canonical_id_accepted(self):
        cfg = self._base()
        cfg['target_frame'] = 'analyzetable_27d0dd09-971f-4392-a84a-9426ba76342a'
        validate_frame_join_multi_config(cfg)  # no raise

    def test_target_frame_accepts_dynamic_references(self):
        # The executor calls get_frame(target_frame, create_if_missing=True), so a name or
        # path — with or without {variable} tokens — resolves and is created if absent, the
        # same as every other step's target. Previously rejected outright, which meant the
        # step could not be saved with the table picker's Dynamic mode at all.
        for target in ('/03 Results/FACT_GL', 'FACT_GL',
                       'FACT_GL_{year}', '/03 Results/{scenario}/FACT_GL'):
            with self.subTest(target=target):
                cfg = self._base()
                cfg['target_frame'] = target
                validate_frame_join_multi_config(cfg)  # no raise

    def test_target_frame_rejects_unresolvable_references(self):
        for target in ('', '   ', None, 42, 'FACT_{year', 'FACT_year}',
                       'FACT\nGL', 'x' * 513):
            with self.subTest(target=target):
                cfg = self._base()
                cfg['target_frame'] = target
                with self.assertRaises(JoinMultiValidationError) as ctx:
                    validate_frame_join_multi_config(cfg)
                self.assertEqual(ctx.exception.reason, 'target_frame_invalid')

    def test_target_columns_target_required(self):
        cfg = self._base()
        del cfg['target_columns'][0]['target']
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        self.assertEqual(ctx.exception.reason, 'target_name_invalid')

    def test_target_columns_target_duplicate_rejected(self):
        cfg = self._base()
        cfg['target_columns'][1]['target'] = cfg['target_columns'][0]['target']
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        self.assertEqual(ctx.exception.reason, 'target_name_duplicate')

    def test_target_columns_dtype_required(self):
        cfg = self._base()
        del cfg['target_columns'][0]['dtype']
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        self.assertEqual(ctx.exception.reason, 'target_column_dtype_invalid')

    def test_target_columns_dtype_must_be_in_enum(self):
        cfg = self._base()
        cfg['target_columns'][0]['dtype'] = 'bogus_type'
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        self.assertEqual(ctx.exception.reason, 'target_column_dtype_invalid')

    def test_target_columns_agg_must_be_in_enum(self):
        cfg = self._base()
        cfg['target_columns'][0]['agg'] = 'not_a_real_agg'
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        self.assertEqual(ctx.exception.reason, 'target_column_agg_invalid')

    def test_target_column_expression_accepted(self):
        # Expression target columns are allowed: they render via the executor's eval_expression
        # with the join aliases in scope, so a multi-alias CASE can be expressed. No source_alias
        # is required (an expression isn't tied to a single source).
        cfg = self._base()
        cfg['target_columns'].append({
            'target': 'computed', 'dtype': 'text',
            'expression': "case((sales.id.isnot(None), sales.id), else_='x')",
        })
        validate_frame_join_multi_config(cfg)  # no raise

    def test_target_column_expression_with_source_rejected(self):
        # An expression AND a source on the same column is two modes — must be exactly one.
        cfg = self._base()
        cfg['target_columns'][0]['expression'] = 'sales.id * 2'  # tc[0] already has `source`
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        self.assertEqual(ctx.exception.reason, 'target_column_mode_required')

    def test_target_column_whitespace_expression_rejected(self):
        # A whitespace-only expression is truthy, so the executor's `if expression:` would select
        # it and crash compile() with SyntaxError. Reject it at validation (matches having).
        cfg = self._base()
        cfg['target_columns'][0]['expression'] = '   '
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        self.assertEqual(ctx.exception.reason, 'target_column_expression_empty')

    def test_target_column_empty_string_expression_ignored(self):
        # Empty string is falsy in the executor too (`if expression:`), so it's treated as no
        # expression — the column stays valid on its existing `source` mode.
        cfg = self._base()
        cfg['target_columns'][0]['expression'] = ''
        validate_frame_join_multi_config(cfg)  # no raise

    def test_target_columns_mode_required(self):
        cfg = self._base()
        # Remove both `source` and `constant` — no mode key.
        del cfg['target_columns'][0]['source']
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        self.assertEqual(ctx.exception.reason, 'target_column_mode_required')

    def test_source_columns_dtype_required(self):
        cfg = self._base()
        del cfg['sources'][0]['source_columns'][0]['dtype']
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        self.assertEqual(ctx.exception.reason, 'source_column_dtype_invalid')

    def test_source_columns_dtype_must_be_in_enum(self):
        cfg = self._base()
        cfg['sources'][0]['source_columns'][0]['dtype'] = 'bogus'
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        self.assertEqual(ctx.exception.reason, 'source_column_dtype_invalid')

    def test_currency_dtype_accepted(self):
        cfg = self._base()
        cfg['sources'][0]['source_columns'][0]['dtype'] = 'currency'
        cfg['target_columns'][0]['dtype'] = 'currency'
        validate_frame_join_multi_config(cfg)  # no raise


class TestRealColumnNamesAndDtypeAliases(unittest.TestCase):
    """sc-23307: real Alteryx column names carry spaces/punctuation, and the converter emits
    PlaidCloud/pandas dtype aliases (String, Int32, …). Both are what the executor already
    handles (get_table_rep quotes the name; sqlalchemy_from_dtype resolves the alias), so the
    validator must accept them — while still blocking quote/control break-out characters and
    genuinely unresolvable dtypes."""

    def _base(self):
        return copy.deepcopy(_strip_meta(FIXTURES['valid_two_source_inner']))

    def test_spaced_and_punctuated_source_column_id_accepted(self):
        # Append the real-named column (rather than rename a join-referenced one) so the test
        # isolates the id-shape rule from the cross-reference rules.
        for name in ('Position Title', 'Years (starting at 1st grade)', '1st Choice', 'A/B split'):
            cfg = self._base()
            cfg['sources'][0]['source_columns'].append({'id': name, 'dtype': 'text'})
            with self.subTest(name=name):
                validate_frame_join_multi_config(cfg)  # no raise

    def test_spaced_column_in_a_join_condition_accepted(self):
        cfg = self._base()
        cfg['sources'][0]['source_columns'][1]['id'] = 'Customer Id'
        cfg['sources'][1]['source_columns'][0]['id'] = 'Cust (Id)'
        cfg['edges'][0]['conditions'][0].update(
            left_expr='sales.Customer Id', right_expr='cust.Cust (Id)')
        validate_frame_join_multi_config(cfg)  # no raise

    def test_a_spaced_between_bound_on_a_known_alias_is_a_column(self):
        # Read as a literal it would pass unchecked and compare against the string itself.
        cfg = self._base()
        cfg['edges'][0]['conditions'] = [{
            'left_expr': 'sales.customer_id', 'operator': 'BETWEEN',
            'between_low': 'cust.no such col', 'right_expr': 'cust.id',
        }]
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        self.assertEqual(ctx.exception.reason, 'between_bound_column_unknown')

    def test_a_between_bound_equal_to_an_alias_name_stays_a_literal(self):
        cfg = self._base()
        cfg['edges'][0]['conditions'] = [
            {'left_expr': 'sales.total', 'operator': 'BETWEEN',
             'between_low': 'cust', 'right_expr': 'sales'},
            {'left_expr': 'sales.customer_id', 'operator': '=', 'right_expr': 'cust.id'},
        ]
        validate_frame_join_multi_config(cfg)  # no raise

    def test_quote_char_in_a_join_condition_rejected(self):
        cfg = self._base()
        cfg['edges'][0]['conditions'][0]['right_expr'] = 'cust.id"'
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        self.assertEqual(ctx.exception.reason, 'right_expr_invalid')

    def test_spaced_target_name_accepted(self):
        cfg = self._base()
        cfg['target_columns'][0]['target'] = 'Sale Id (primary)'
        validate_frame_join_multi_config(cfg)  # no raise

    def test_quote_and_control_chars_in_source_column_id_rejected(self):
        for bad in ('col"name', 'col`name', 'col\\name', 'col\nname', 'col\x00name'):
            cfg = self._base()
            cfg['sources'][0]['source_columns'][0]['id'] = bad
            with self.subTest(bad=repr(bad)):
                with self.assertRaises(JoinMultiValidationError) as ctx:
                    validate_frame_join_multi_config(cfg)
                self.assertEqual(ctx.exception.reason, 'source_column_invalid')

    def test_empty_and_overlong_source_column_id_rejected(self):
        for bad in ('', 'x' * 256):
            cfg = self._base()
            cfg['sources'][0]['source_columns'][0]['id'] = bad
            with self.subTest(length=len(bad)):
                with self.assertRaises(JoinMultiValidationError) as ctx:
                    validate_frame_join_multi_config(cfg)
                self.assertEqual(ctx.exception.reason, 'source_column_invalid')

    def test_plaidcloud_dtype_aliases_accepted(self):
        # These are exactly what map_alteryx_type / the converter emit; the executor resolves
        # each via sqlalchemy_from_dtype, so the validator must too.
        for dtype in ('String', 'Int32', 'Int64', 'Float64', 'Boolean', 'Decimal', 'varchar', 'datetime64'):
            cfg = self._base()
            cfg['sources'][0]['source_columns'][0]['dtype'] = dtype
            cfg['target_columns'][0]['dtype'] = dtype
            with self.subTest(dtype=dtype):
                validate_frame_join_multi_config(cfg)  # no raise

    def test_unresolvable_dtype_still_rejected(self):
        for dtype in ('bogus', 'notatype', ''):
            cfg = self._base()
            cfg['sources'][0]['source_columns'][0]['dtype'] = dtype
            with self.subTest(dtype=dtype):
                with self.assertRaises(JoinMultiValidationError) as ctx:
                    validate_frame_join_multi_config(cfg)
                self.assertEqual(ctx.exception.reason, 'source_column_dtype_invalid')

    def test_user_supplied_datastore_dialect_rejected_at_save_time(self):
        """Save-time hook (dialect=None) must reject user-supplied datastore_dialect to
        prevent FULL OUTER bypass on Databend tenants."""
        cfg = self._base()
        cfg['datastore_dialect'] = 'starrocks'
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg, dialect=None)
        self.assertEqual(ctx.exception.reason, 'datastore_dialect_not_user_settable')

    def test_user_supplied_datastore_dialect_accepted_at_execute_time(self):
        """Execute-time validator (dialect=<framework-injected>) accepts the value since
        the framework merged it in."""
        cfg = self._base()
        cfg['datastore_dialect'] = 'starrocks'  # framework injected
        validate_frame_join_multi_config(cfg, dialect='starrocks')  # no raise


class TestRound12HavingAndSourceWhereGaps(unittest.TestCase):
    """Round-12 reconfirmed contract gaps for `having` and `source_where` paths that prior
    rounds documented but never closed. Each test exercises one rule that round-12 added."""

    def _base(self):
        return copy.deepcopy(_strip_meta(FIXTURES['valid_two_source_inner']))

    def test_whitespace_only_having_rejected(self):
        cfg = self._base()
        cfg['having'] = '   '
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        self.assertEqual(ctx.exception.reason, 'having_empty_or_whitespace')

    def test_empty_string_having_accepted(self):
        """Empty string having is equivalent to no having — accepted (validator treats as absent)."""
        cfg = self._base()
        cfg['having'] = ''
        validate_frame_join_multi_config(cfg)

    def test_valid_having_passes(self):
        cfg = _strip_meta(FIXTURES['valid_with_having_and_source_where'])
        validate_frame_join_multi_config(cfg)

    def test_alias_qualified_source_where_rejected(self):
        """source_where='alias.col > 0' fails at execute time because eval_expression's
        safe_dict only has `table1`. Validator rejects to prevent the cryptic runtime error."""
        cfg = self._base()
        cfg['sources'][0]['source_where'] = 'sales.customer_id > 0'  # 'sales' is the alias
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        self.assertEqual(ctx.exception.reason, 'source_where_alias_qualified_ref')

    def test_table1_qualified_source_where_accepted(self):
        """table1.col is the canonical form per get_safe_dict's table_numbering_start=1."""
        cfg = self._base()
        cfg['sources'][0]['source_where'] = 'table1.customer_id > 0'
        validate_frame_join_multi_config(cfg)

    def test_bare_column_source_where_accepted(self):
        """Bare column names should work; eval_expression's safe_dict exposes them."""
        cfg = self._base()
        cfg['sources'][0]['source_where'] = 'customer_id > 0'
        validate_frame_join_multi_config(cfg)

    def _where_problems(self, where):
        problems = getattr(fjmv, 'source_where_column_problems', None)
        self.assertIsNotNone(problems, 'source_where_column_problems does not exist')
        cfg = self._base()
        cfg['sources'][0]['source_where'] = where
        return problems(cfg)

    def test_source_where_get_column_not_in_source_columns_flagged(self):
        for where in ('get_column(table, "GL Support") == 1', "get_column(table1, 'GL Support') == 1",
                      'table1.gl_support == 1', 'table.gl_support == 1'):
            with self.subTest(where=where):
                self.assertEqual(1, len(self._where_problems(where)))

    def test_source_where_columns_that_are_source_columns_are_not_flagged(self):
        self.assertEqual([], self._where_problems("get_column(table, 'customer_id') > 0 and table1.customer_id > 0"))

    def test_source_where_text_inside_a_quoted_literal_is_not_flagged(self):
        self.assertEqual([], self._where_problems("customer_id == 'table1.foo' or note == 'get_column(table, \"a\")'"))

    def test_a_stored_dead_source_where_still_validates_so_restore_and_clone_keep_working(self):
        cfg = self._base()
        cfg['sources'][0]['source_where'] = 'get_column(table, "GL Support") == 1'
        validate_frame_join_multi_config(cfg)

    def test_whitespace_only_source_where_treated_as_absent(self):
        """Whitespace-only source_where is silently dropped (executor's `if where:` skips empty)."""
        cfg = self._base()
        cfg['sources'][0]['source_where'] = '   '
        validate_frame_join_multi_config(cfg)  # no raise — treated as absent


#: Whether each declared dtype may be a join key. Written out rather than read off the registry,
#: which would make the assertion tautological, and rather than derived from
#: `sqlalchemy_from_dtype`, which is the accidental old contract that would demand `vector` be
#: joinable. This is the pin the BLOCKER asked for: the effective contract before this change was
#: `_DTYPE_ENUM` **union everything sqlalchemy_from_dtype resolves**, and the registry mirrored
#: only the first half -- so `varchar`, `geometry` and `geography` silently flipped from accepted
#: to refused, and a workflow saved before the deploy would fail its Layer-2 check at execute
#: time. They are True here because sc-30345's own rule is that a declaration reproduces today's
#: behaviour, warts included; whether a geometry column *should* be a legal key is a separate,
#: deliberate decision. `vector` and `bitmap` are the only False entries: neither can appear in
#: a config saved before this epic.
JOIN_KEY_VOCABULARY = {
    'text': True, 'varchar': True, 'boolean': True, 'tinyint': True, 'smallint': True,
    'integer': True, 'bigint': True, 'serial': True, 'bigserial': True, 'numeric': True,
    'decimal': True, 'float': True, 'double': True, 'currency': True, 'date': True,
    'time': True, 'timestamp': True, 'interval': True, 'json': True, 'uuid': True,
    'largebinary': True, 'geometry': True, 'geography': True,
    'bitmap': False, 'vector': False,
}


class TestJoinKeyVocabulary(unittest.TestCase):
    """Pins join-key admission across the whole declared vocabulary, so a narrowing cannot pass
    unnoticed the way this one did."""

    def _base(self):
        return copy.deepcopy(_strip_meta(FIXTURES['valid_two_source_inner']))

    def test_every_declared_dtype_is_classified(self):
        """A newly declared dtype must be given a join-key answer here, not silently inherit one."""
        self.assertEqual(set(DTYPES), set(JOIN_KEY_VOCABULARY))

    def test_join_key_admission_matches_the_vocabulary(self):
        for dtype, joinable in sorted(JOIN_KEY_VOCABULARY.items()):
            cfg = self._base()
            # sales.customer_id = cust.id is the fixture's only join condition.
            cfg['sources'][0]['source_columns'][1]['dtype'] = dtype
            cfg['sources'][1]['source_columns'][0]['dtype'] = dtype
            with self.subTest(dtype=dtype, joinable=joinable):
                if joinable:
                    # A failure here means a dtype LOST join-key acceptance, which is a
                    # regression in the registry declaration, not in this test. varchar,
                    # geometry and geography are the three that had silently lost it; plaid-rpc
                    # 1.16.0 declares them joinable_as_key=True, which is why this package needs
                    # that release.
                    validate_frame_join_multi_config(cfg)
                else:
                    with self.assertRaises(JoinMultiValidationError) as ctx:
                        validate_frame_join_multi_config(cfg)
                    self.assertEqual('left_expr_dtype_not_joinable', ctx.exception.reason)


class TestReasonVocabulary(unittest.TestCase):

    def test_reason_vocabulary_matches_the_source(self):
        """`_REASONS` is the vocabulary a client maps to translated messages, and the module
        docstring has always pointed at it. Keep it exhaustive in both directions."""
        source = inspect.getsource(fjmv)
        raised = set(re.findall(r"_err\(\s*'([a-z0-9_]+)'", source))
        raised |= set(re.findall(r"_require_joinable\(\s*alias_to_dtypes,[^)]*?'([a-z0-9_]+)'", source))
        self.assertEqual(raised, set(_REASONS))


class TestDtypeRoles(unittest.TestCase):
    """The dtype check is per role. `_dtype_ok`'s fallback used to accept anything
    sqlalchemy_from_dtype resolved, so a dtype became a legal join key and aggregation target
    the moment it gained a SQLAlchemy type."""

    def _base(self):
        return copy.deepcopy(_strip_meta(FIXTURES['valid_two_source_inner']))

    def _reason(self, cfg):
        with self.assertRaises(JoinMultiValidationError) as ctx:
            validate_frame_join_multi_config(cfg)
        return ctx.exception.reason

    def test_a_non_joinable_dtype_is_refused_on_the_left_of_a_join_condition(self):
        cfg = self._base()
        cfg['sources'][0]['source_columns'][1]['dtype'] = 'vector'  # sales.customer_id
        self.assertEqual('left_expr_dtype_not_joinable', self._reason(cfg))

    def test_a_non_joinable_dtype_is_refused_on_the_right_of_a_join_condition(self):
        cfg = self._base()
        cfg['sources'][1]['source_columns'][0]['dtype'] = 'vector'  # cust.id
        self.assertEqual('right_expr_dtype_not_joinable', self._reason(cfg))

    def test_a_non_joinable_dtype_is_refused_as_a_between_bound(self):
        cfg = self._base()
        cfg['sources'][0]['source_columns'][2]['dtype'] = 'vector'  # sales.total
        cfg['edges'][0]['conditions'] = [{
            'left_expr': 'sales.customer_id', 'operator': 'BETWEEN',
            'between_low': 'sales.total', 'right_expr': 'cust.id',
        }]
        self.assertEqual('between_bound_dtype_not_joinable', self._reason(cfg))

    def test_a_between_over_two_literals_is_a_filter_not_a_join_key(self):
        """item 8: nothing is compared to the left column but constants, so its dtype is not
        being used as a key."""
        cfg = self._base()
        cfg['sources'][0]['source_columns'][2]['dtype'] = 'vector'
        cfg['edges'][0]['conditions'] = [
            {'left_expr': 'sales.total', 'operator': 'BETWEEN',
             'between_low': 'a', 'right_expr': 'z'},
            {'left_expr': 'sales.customer_id', 'operator': '=', 'right_expr': 'cust.id'},
        ]
        validate_frame_join_multi_config(cfg)

    def test_a_non_joinable_dtype_passes_through_as_an_ordinary_column(self):
        """The objective the blanket deny would contradict: a table carrying such a column
        still joins, and the column still reaches the output."""
        cfg = self._base()
        cfg['sources'][0]['source_columns'][2]['dtype'] = 'vector'
        cfg['target_columns'].append({
            'source_alias': 'sales', 'source': 'sales.total', 'target': 'embedding', 'dtype': 'vector',
        })
        validate_frame_join_multi_config(cfg)

    def test_a_non_joinable_dtype_may_still_be_filtered_for_null(self):
        """IS NULL compares a column to nothing, so it is a filter rather than a join key."""
        cfg = self._base()
        cfg['sources'][0]['source_columns'][2]['dtype'] = 'vector'
        cfg['edges'][0]['conditions'] = [
            {'left_expr': 'sales.total', 'operator': 'IS NOT NULL'},
            {'left_expr': 'sales.customer_id', 'operator': '=', 'right_expr': 'cust.id'},
        ]
        validate_frame_join_multi_config(cfg)

    def test_a_dtype_that_refuses_aggregation_is_refused_as_an_agg_target(self):
        for agg in ('sum', 'min', 'max', 'avg', 'sum_null', 'min_null'):
            cfg = self._base()
            cfg['target_columns'][0]['dtype'] = 'vector'
            cfg['target_columns'][0]['agg'] = agg
            with self.subTest(agg=agg):
                self.assertEqual('target_column_dtype_not_aggregatable', self._reason(cfg))

    def test_the_same_dtype_is_accepted_as_a_group_target(self):
        for agg in ('group', 'group_null', 'dont_group', None):
            cfg = self._base()
            cfg['target_columns'][0]['dtype'] = 'vector'
            cfg['target_columns'][0]['agg'] = agg
            with self.subTest(agg=agg):
                validate_frame_join_multi_config(cfg)

    def test_the_same_dtype_may_still_be_counted(self):
        """item 3: COUNT reads no value semantics, so it is valid for any storable type."""
        for agg in ('count', 'count_null', 'count_distinct', 'count_distinct_null'):
            cfg = self._base()
            cfg['target_columns'][0]['dtype'] = 'vector'
            cfg['target_columns'][0]['agg'] = agg
            with self.subTest(agg=agg):
                validate_frame_join_multi_config(cfg)

    def test_a_dtype_that_is_not_aggregatable_but_is_orderable_still_aggregates(self):
        """item 3: gating on `aggregatable` instead would refuse MIN(<text>) and
        MAX(<timestamp>), which frame_lookup emits for every non-key column."""
        for dtype in ('text', 'boolean', 'date', 'timestamp', 'json', 'largebinary'):
            self.assertFalse(DTYPES[dtype].aggregatable)
            for agg in ('min', 'max', 'sum'):
                cfg = self._base()
                cfg['target_columns'][0]['dtype'] = dtype
                cfg['target_columns'][0]['agg'] = agg
                with self.subTest(dtype=dtype, agg=agg):
                    validate_frame_join_multi_config(cfg)

    def test_an_aggregatable_dtype_is_still_accepted_as_an_agg_target(self):
        cfg = self._base()
        cfg['target_columns'][0]['agg'] = 'sum'
        validate_frame_join_multi_config(cfg)

    def test_only_an_unsupported_dtype_reads_as_a_bad_dtype(self):
        """`except Exception` made an ImportError indistinguishable from an unresolvable dtype,
        so a broken install reported the user's config as invalid."""
        with mock.patch.object(fjmv, 'admit_dtype', side_effect=ImportError('no rpc')):
            with self.assertRaises(ImportError):
                validate_frame_join_multi_config(self._base())


if __name__ == '__main__':
    unittest.main()
