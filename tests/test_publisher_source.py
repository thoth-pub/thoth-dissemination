import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import publisher_source
from publisher_source import (
    COMPARISON_SCHEMA_VERSION,
    DESTINATIONS,
    DISSEMINATION_PLATFORMS,
    MODE_API,
    MODE_COMPARE,
    MODE_ENV,
    PLATFORM_OPTION_FIELDS,
    LinkedPlatformMismatchError,
    PlatformOptionContractError,
    PublisherDiscoveryError,
    PublisherSourceConfigurationError,
    api_platforms_for,
    build_comparison_report,
    comparison_report_error,
    discover_api_publisher_ids,
    expected_platform_options,
    main,
    parse_source_modes,
    resolve_source_mode,
    sanitise_detail,
    serialise_comparison_report,
    summarise_comparison,
    supports_publisher_discovery,
    validate_platform_option_contract,
    validate_platform_options,
    write_comparison_report,
)
from thothapi import (
    DISTRIBUTION_PLATFORM_OPTIONS_QUERY,
    DISTRIBUTION_PLATFORM_PUBLISHERS_QUERY,
    DISTRIBUTION_PLATFORM_PUBLISHER_COUNT_QUERY,
    ThothGraphQLResponseError,
    ThothGraphQLTransportError,
    ThothPublisherDiscoveryError,
    get_distribution_platform_options,
    get_distribution_platform_publisher_ids,
)


ROOT = Path(__file__).resolve().parents[1]
BULK_WORKFLOW = ROOT / '.github' / 'workflows' / 'bulk_disseminate.yml'

PUBLISHER_A = 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa'
PUBLISHER_B = 'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb'
PUBLISHER_C = 'cccccccc-cccc-4ccc-8ccc-cccccccccccc'

# The 17 pinned DistributionPlatform values of thoth-pub/thoth v1.7.0
# (commit 40e9c06d4ab76217c3ef277dd539d3b5580e2bb8).
PINNED_DISTRIBUTION_PLATFORMS = (
    'INTERNET_ARCHIVE',
    'OAPEN',
    'DOAB',
    'SCIENCE_OPEN',
    'CAMBRIDGE_UNIVERSITY_LIBRARY',
    'CROSSREF',
    'FIGSHARE',
    'ZENODO',
    'PROJECT_MUSE',
    'JSTOR',
    'EBSCO_HOST',
    'PROQUEST_EBOOK_CENTRAL',
    'GOOGLE_PLAY',
    'BKCI',
    'OCLC_KB',
    'EX_LIBRIS_KB',
    'JISC_NBK',
)

# The pinned v1.7.0 `distributionPlatformOptions` contract, transcribed
# independently of `publisher_source` from the pinned upstream descriptors in
# `thoth-api/src/model/publisher_distribution_platform/mod.rs`, in the
# canonical declaration order that upstream declares binding.
PINNED_PLATFORM_OPTIONS = (
    ('INTERNET_ARCHIVE', 'Internet Archive', None, 'AUTOMATIC_PUSH', True),
    ('OAPEN', 'OAPEN', 'OAPEN_DOAB', 'AUTOMATIC_PUSH', True),
    ('DOAB', 'DOAB', 'OAPEN_DOAB', 'AUTOMATIC_PUSH', True),
    ('SCIENCE_OPEN', 'ScienceOpen', None, 'MANUAL', True),
    ('CAMBRIDGE_UNIVERSITY_LIBRARY', 'Cambridge University Library', None,
     'AUTOMATIC_PUSH', True),
    ('CROSSREF', 'Crossref', None, 'AUTOMATIC_PUSH', True),
    ('FIGSHARE', 'Figshare', None, 'AUTOMATIC_PUSH', True),
    ('ZENODO', 'Zenodo', None, 'AUTOMATIC_PUSH', True),
    ('PROJECT_MUSE', 'Project MUSE', None, 'AUTOMATIC_PUSH', True),
    ('JSTOR', 'JSTOR', None, 'AUTOMATIC_PUSH', True),
    ('EBSCO_HOST', 'EBSCOHost', None, 'AUTOMATIC_PUSH', True),
    ('PROQUEST_EBOOK_CENTRAL', 'ProQuest Ebook Central', None,
     'AUTOMATIC_PUSH', True),
    ('GOOGLE_PLAY', 'Google Play Books', None, 'AUTOMATIC_PUSH', True),
    ('BKCI', 'Book Citation Index', None, 'AUTOMATIC_PUSH', True),
    ('OCLC_KB', 'OCLC Knowledge Base', None, 'PULL_FEED', True),
    ('EX_LIBRIS_KB', 'Ex Libris Knowledge Base', None, 'PULL_FEED', True),
    ('JISC_NBK', 'Jisc NBK', None, 'AUTOMATIC_PUSH', False),
)


def pinned_options():
    """Render the pinned contract as a live-shaped API response."""
    return [
        {
            'platform': platform,
            'displayLabel': display_label,
            'linkedGroup': linked_group,
            'backCatalogueBehaviour': behaviour,
            'assignable': assignable,
        }
        for platform, display_label, linked_group, behaviour, assignable
        in PINNED_PLATFORM_OPTIONS
    ]


def options_with(platform=None, **changes):
    """Return the pinned options with one platform's row altered."""
    options = pinned_options()
    if platform is not None:
        for option in options:
            if option['platform'] == platform:
                option.update(changes)
    return options


def options_response(options):
    return {'data': {'distributionPlatformOptions': options}}


def publisher_query_failure_client(error):
    """A stub with a compatible option contract but failing discovery."""
    thoth = MagicMock()

    def execute(query, variables):
        if query == DISTRIBUTION_PLATFORM_OPTIONS_QUERY:
            return options_response(pinned_options())
        raise error

    thoth.client.execute.side_effect = execute
    return thoth


def load_yaml(path):
    """Parse workflow YAML semantically using Ruby's standard YAML parser."""
    program = (
        'data=YAML.safe_load(File.read(ARGV[0]), aliases: true);'
        'data["on"]=data.delete(true) if data.key?(true);'
        'puts JSON.generate(data)'
    )
    result = subprocess.run(
        ['ruby', '-rjson', '-ryaml', '-e', program, str(path)],
        check=True,
        capture_output=True,
        text=True,
    )
    return json.loads(result.stdout)


def publisher_page(publisher_ids):
    return {
        'data': {
            'publishersByDistributionPlatform': [
                {'publisherId': publisher_id} for publisher_id in publisher_ids
            ],
        },
    }


def count_page(count):
    return {'data': {'publisherCountByDistributionPlatform': count}}


def discovery_client(assignments, page_size=100, options=None,
                     options_error=None):
    """A Thoth stub answering option, count and page queries."""
    thoth = MagicMock()

    def execute(query, variables):
        if query == DISTRIBUTION_PLATFORM_OPTIONS_QUERY:
            if options_error is not None:
                raise options_error
            return options_response(
                pinned_options() if options is None else options)
        platform = variables['platform']
        publisher_ids = sorted(assignments.get(platform, []))
        if query == DISTRIBUTION_PLATFORM_PUBLISHER_COUNT_QUERY:
            return count_page(len(publisher_ids))
        offset = variables['offset']
        limit = variables['limit']
        return publisher_page(publisher_ids[offset:offset + limit])

    thoth.client.execute.side_effect = execute
    return thoth


class TestSourceModeConfiguration(unittest.TestCase):

    def test_missing_and_empty_configuration_resolve_to_env(self):
        for value in (None, '', '   '):
            with self.subTest(value=value):
                self.assertEqual(parse_source_modes(value), {})
                self.assertEqual(
                    resolve_source_mode('OAPEN', value), MODE_ENV)

    def test_missing_platform_key_resolves_to_env(self):
        self.assertEqual(
            resolve_source_mode(
                'OAPEN', json.dumps({'InternetArchive': MODE_COMPARE})),
            MODE_ENV,
        )

    def test_configured_modes_are_resolved_exactly(self):
        raw = json.dumps({'OAPEN': 'compare', 'InternetArchive': 'api'})
        self.assertEqual(resolve_source_mode('OAPEN', raw), MODE_COMPARE)
        self.assertEqual(
            resolve_source_mode('InternetArchive', raw), MODE_API)

    def test_environment_variable_is_used_when_no_value_is_passed(self):
        with patch.dict(os.environ, {
                'PUBLISHER_SOURCE_MODES': json.dumps({'OAPEN': 'compare'})}):
            self.assertEqual(resolve_source_mode('OAPEN'), MODE_COMPARE)

    def test_malformed_json_is_a_visible_configuration_failure(self):
        for value in ('not-json', '{', '[1,'):
            with self.subTest(value=value), self.assertRaises(
                    PublisherSourceConfigurationError):
                parse_source_modes(value)

    def test_non_object_configuration_fails(self):
        for value in ('[]', '"env"', '3', 'true', 'null'):
            with self.subTest(value=value), self.assertRaises(
                    PublisherSourceConfigurationError):
                parse_source_modes(value)

    def test_non_string_mode_fails(self):
        for value in (json.dumps({'OAPEN': 1}), json.dumps({'OAPEN': None}),
                      json.dumps({'OAPEN': ['compare']})):
            with self.subTest(value=value), self.assertRaises(
                    PublisherSourceConfigurationError):
                parse_source_modes(value)

    def test_unsupported_mode_fails(self):
        for mode in ('ENV', 'Compare', 'observe', 'legacy', ''):
            with self.subTest(mode=mode), self.assertRaises(
                    PublisherSourceConfigurationError):
                parse_source_modes(json.dumps({'OAPEN': mode}))

    def test_unknown_dissemination_platform_key_fails(self):
        for platform in ('Oapen', 'DOAB', 'OCLC_KB', 'MUSE'):
            with self.subTest(platform=platform), self.assertRaises(
                    PublisherSourceConfigurationError):
                parse_source_modes(json.dumps({platform: 'compare'}))

    def test_retired_platform_keys_fail_in_every_mode(self):
        # A leftover CUL or Figshare key fails every pathway's selection, so
        # the repository variable must not carry one when #101 is released
        for platform in ('CUL', 'Figshare'):
            for mode in (MODE_ENV, MODE_COMPARE, MODE_API):
                with self.subTest(platform=platform, mode=mode), \
                        self.assertRaises(PublisherSourceConfigurationError):
                    parse_source_modes(json.dumps({platform: mode}))

    def test_no_wildcard_key_can_activate_a_non_legacy_mode(self):
        for key in ('*', '', 'all', 'ALL', 'default', 'DEFAULT'):
            for mode in ('compare', 'api', 'env'):
                with self.subTest(key=key, mode=mode), self.assertRaises(
                        PublisherSourceConfigurationError):
                    parse_source_modes(json.dumps({key: mode}))

    def test_non_legacy_mode_is_rejected_for_manual_only_platforms(self):
        for mode in ('compare', 'api'):
            with self.subTest(mode=mode), self.assertRaises(
                    PublisherSourceConfigurationError):
                resolve_source_mode(
                    'ScienceOpen', json.dumps({'ScienceOpen': mode}))

    def test_env_remains_available_for_manual_only_platforms(self):
        self.assertEqual(
            resolve_source_mode(
                'ScienceOpen', json.dumps({'ScienceOpen': 'env'})),
            MODE_ENV,
        )


class TestPlatformClassification(unittest.TestCase):

    def test_every_pinned_platform_is_classified_exactly_once(self):
        self.assertEqual(
            tuple(
                destination.api_platform for destination in DESTINATIONS),
            PINNED_DISTRIBUTION_PLATFORMS + ('OAI_PMH',),
        )

    def test_classification_has_no_wildcard_or_fallback_entry(self):
        api_platforms = {
            destination.api_platform for destination in DESTINATIONS}
        for value in ('*', 'OTHER', 'UNKNOWN', 'DEFAULT', ''):
            self.assertNotIn(value, api_platforms)

    def test_unknown_upstream_platform_fails_closed(self):
        with self.assertRaises(PublisherSourceConfigurationError):
            publisher_source.destination_for_api_platform('NEW_PLATFORM')

    def test_each_dissemination_platform_maps_to_its_api_platforms(self):
        expected = {
            'InternetArchive': ('INTERNET_ARCHIVE',),
            'OAPEN': ('OAPEN', 'DOAB'),
            'Crossref': ('CROSSREF',),
            'Zenodo': ('ZENODO',),
            'ProjectMUSE': ('PROJECT_MUSE',),
            'JSTOR': ('JSTOR',),
            'EBSCOHost': ('EBSCO_HOST',),
            'ProQuest': ('PROQUEST_EBOOK_CENTRAL',),
            'GooglePlay': ('GOOGLE_PLAY',),
            'BKCI': ('BKCI',),
        }
        for platform, api_platforms in expected.items():
            with self.subTest(platform=platform):
                self.assertEqual(
                    api_platforms_for(platform), api_platforms)

    def test_oapen_and_doab_share_one_execution_adapter(self):
        self.assertEqual(api_platforms_for('OAPEN'), ('OAPEN', 'DOAB'))
        doab = publisher_source.destination_for_api_platform('DOAB')
        self.assertIsNone(doab.dissemination_platform)
        self.assertEqual(
            doab.linked_group,
            publisher_source.destination_for_api_platform(
                'OAPEN').linked_group,
        )

    def test_manual_pull_feed_and_inactive_platforms_have_no_pathway(self):
        expected = {
            'SCIENCE_OPEN': 'manual',
            'OCLC_KB': 'pull_feed',
            'EX_LIBRIS_KB': 'pull_feed',
            'JISC_NBK': 'inactive',
        }
        for api_platform, classification in expected.items():
            with self.subTest(api_platform=api_platform):
                destination = publisher_source.destination_for_api_platform(
                    api_platform)
                self.assertEqual(destination.classification, classification)
                self.assertFalse(destination.supports_publisher_discovery)

    def test_retired_platforms_are_known_but_deprecated(self):
        for api_platform in ('CAMBRIDGE_UNIVERSITY_LIBRARY', 'FIGSHARE'):
            with self.subTest(api_platform=api_platform):
                destination = publisher_source.destination_for_api_platform(
                    api_platform)
                self.assertEqual(destination.classification, 'deprecated')
                self.assertEqual(
                    publisher_source.CLASSIFICATION_DEPRECATED, 'deprecated')
                self.assertIsNone(destination.dissemination_platform)
                self.assertFalse(destination.supports_publisher_discovery)
                # The upstream descriptor is still the pinned one
                self.assertTrue(destination.assignable)
                self.assertEqual(
                    destination.back_catalogue_behaviour, 'AUTOMATIC_PUSH')
        self.assertNotIn(
            publisher_source.CLASSIFICATION_DEPRECATED,
            publisher_source.AUTOMATED_CLASSIFICATIONS)
        for platform in ('CUL', 'Figshare'):
            with self.subTest(platform=platform):
                self.assertNotIn(platform, DISSEMINATION_PLATFORMS)

    def test_pull_feed_and_inactive_platforms_are_not_dissemination_targets(
            self):
        for api_platform in ('OCLC_KB', 'EX_LIBRIS_KB', 'JISC_NBK'):
            with self.subTest(api_platform=api_platform):
                destination = publisher_source.destination_for_api_platform(
                    api_platform)
                self.assertIsNone(destination.dissemination_platform)
                self.assertNotIn(api_platform, DISSEMINATION_PLATFORMS)

    def test_unmapped_dissemination_platform_fails_closed(self):
        for platform in (
                'OCLC_KB', 'NotAPlatform', 'DOAB', None, 'CUL', 'Figshare'):
            with self.subTest(platform=platform):
                self.assertFalse(supports_publisher_discovery(platform))
                with self.assertRaises(PublisherSourceConfigurationError):
                    api_platforms_for(platform)

    def test_supported_platforms_cover_every_automated_selector(self):
        for platform in DISSEMINATION_PLATFORMS:
            with self.subTest(platform=platform):
                self.assertEqual(
                    supports_publisher_discovery(platform),
                    platform != 'ScienceOpen',
                )


class TestApiPaginationAndReconciliation(unittest.TestCase):

    def test_count_query_precedes_the_publisher_pages(self):
        thoth = discovery_client({'CROSSREF': [PUBLISHER_A]})
        get_distribution_platform_publisher_ids(thoth, 'CROSSREF')
        queries = [
            call.args[0] for call in thoth.client.execute.call_args_list]
        self.assertEqual(
            queries[0], DISTRIBUTION_PLATFORM_PUBLISHER_COUNT_QUERY)
        self.assertEqual(queries[1], DISTRIBUTION_PLATFORM_PUBLISHERS_QUERY)

    def test_pages_use_an_explicit_positive_bounded_limit(self):
        thoth = discovery_client({'CROSSREF': [PUBLISHER_A]})
        get_distribution_platform_publisher_ids(thoth, 'CROSSREF')
        page_calls = [
            call.args[1] for call in thoth.client.execute.call_args_list
            if call.args[0] == DISTRIBUTION_PLATFORM_PUBLISHERS_QUERY
        ]
        for variables in page_calls:
            self.assertIsInstance(variables['limit'], int)
            self.assertGreater(variables['limit'], 0)
            self.assertLessEqual(variables['limit'], 100)
            self.assertIsNotNone(variables['limit'])

    def test_null_or_zero_page_sizes_are_rejected(self):
        for page_size in (None, 0, -1, 101, 1.5, True, '100'):
            with self.subTest(page_size=page_size), self.assertRaises(
                    ValueError):
                get_distribution_platform_publisher_ids(
                    MagicMock(), 'CROSSREF', page_size=page_size)

    def test_query_requests_deterministic_publisher_id_ascending_order(self):
        self.assertIn(
            'order: {field: PUBLISHER_ID, direction: ASC}',
            DISTRIBUTION_PLATFORM_PUBLISHERS_QUERY,
        )
        self.assertIn(
            'publishersByDistributionPlatform',
            DISTRIBUTION_PLATFORM_PUBLISHERS_QUERY,
        )
        self.assertIn(
            'publisherCountByDistributionPlatform',
            DISTRIBUTION_PLATFORM_PUBLISHER_COUNT_QUERY,
        )

    def test_pagination_continues_to_completion(self):
        publisher_ids = [
            '00000000-0000-4000-8000-{:012x}'.format(number)
            for number in range(250)
        ]
        thoth = discovery_client({'CROSSREF': publisher_ids})
        resolved = get_distribution_platform_publisher_ids(thoth, 'CROSSREF')
        self.assertEqual(resolved, sorted(publisher_ids))
        offsets = [
            call.args[1]['offset']
            for call in thoth.client.execute.call_args_list
            if call.args[0] == DISTRIBUTION_PLATFORM_PUBLISHERS_QUERY
        ]
        self.assertEqual(offsets, [0, 100, 200])

    def test_smaller_explicit_page_sizes_are_honoured(self):
        publisher_ids = [PUBLISHER_A, PUBLISHER_B, PUBLISHER_C]
        thoth = discovery_client({'CROSSREF': publisher_ids})
        resolved = get_distribution_platform_publisher_ids(
            thoth, 'CROSSREF', page_size=2)
        self.assertEqual(resolved, sorted(publisher_ids))

    def test_count_mismatch_fails_closed(self):
        thoth = MagicMock()
        thoth.client.execute.side_effect = [
            count_page(3), publisher_page([PUBLISHER_A, PUBLISHER_B])]
        with self.assertRaises(ThothPublisherDiscoveryError):
            get_distribution_platform_publisher_ids(thoth, 'CROSSREF')

    def test_more_publishers_than_reported_fails_closed(self):
        thoth = MagicMock()
        thoth.client.execute.side_effect = [
            count_page(1), publisher_page([PUBLISHER_A, PUBLISHER_B])]
        with self.assertRaises(ThothPublisherDiscoveryError):
            get_distribution_platform_publisher_ids(thoth, 'CROSSREF')

    def test_duplicate_publisher_identity_fails_closed(self):
        thoth = MagicMock()
        thoth.client.execute.side_effect = [
            count_page(2), publisher_page([PUBLISHER_A, PUBLISHER_A])]
        with self.assertRaises(ThothPublisherDiscoveryError):
            get_distribution_platform_publisher_ids(thoth, 'CROSSREF')

    def test_invalid_publisher_identity_fails_closed(self):
        for page in (
                publisher_page(['not-a-uuid']),
                {'data': {'publishersByDistributionPlatform': [
                    {'publisherId': None}]}},
                {'data': {'publishersByDistributionPlatform': ['x']}},
                {'data': {'publishersByDistributionPlatform': {}}},
                {'data': {}},
        ):
            with self.subTest(page=page):
                thoth = MagicMock()
                thoth.client.execute.side_effect = [count_page(1), page]
                with self.assertRaises((
                        ThothPublisherDiscoveryError,
                        ThothGraphQLTransportError)):
                    get_distribution_platform_publisher_ids(thoth, 'CROSSREF')

    def test_invalid_count_fails_closed(self):
        for count in (None, -1, '3', True, {}):
            with self.subTest(count=count):
                thoth = MagicMock()
                thoth.client.execute.return_value = count_page(count)
                with self.assertRaises((
                        ThothPublisherDiscoveryError,
                        ThothGraphQLTransportError)):
                    get_distribution_platform_publisher_ids(thoth, 'CROSSREF')

    def test_publisher_ids_are_normalised_and_sorted(self):
        thoth = MagicMock()
        thoth.client.execute.side_effect = [
            count_page(2),
            publisher_page([PUBLISHER_B.upper(), PUBLISHER_A]),
        ]
        self.assertEqual(
            get_distribution_platform_publisher_ids(thoth, 'CROSSREF'),
            [PUBLISHER_A, PUBLISHER_B],
        )

    def test_zero_count_is_reconciled_against_an_empty_page(self):
        thoth = discovery_client({'CROSSREF': []})
        self.assertEqual(
            get_distribution_platform_publisher_ids(thoth, 'CROSSREF'), [])
        self.assertEqual(thoth.client.execute.call_count, 2)

    def test_zero_count_with_a_non_empty_page_fails_closed(self):
        thoth = MagicMock()
        thoth.client.execute.side_effect = [
            count_page(0), publisher_page([PUBLISHER_A])]
        with self.assertRaises(ThothPublisherDiscoveryError):
            get_distribution_platform_publisher_ids(thoth, 'CROSSREF')

    def test_transport_failure_fails_closed(self):
        thoth = MagicMock()
        thoth.client.execute.side_effect = RuntimeError('connection reset')
        with self.assertRaises(ThothGraphQLTransportError):
            get_distribution_platform_publisher_ids(thoth, 'CROSSREF')

    def test_graphql_errors_are_sanitised_to_message_and_path(self):
        thoth = MagicMock()
        thoth.client.execute.return_value = {
            'errors': [{
                'message': 'useful failure',
                'path': ['publisherCountByDistributionPlatform'],
                'extensions': {'debug': 'internal-secret-detail'},
            }],
        }
        with self.assertRaises(ThothGraphQLResponseError) as raised:
            get_distribution_platform_publisher_ids(thoth, 'CROSSREF')
        self.assertIn('useful failure', str(raised.exception))
        self.assertNotIn('internal-secret-detail', str(raised.exception))


class TestLinkedPlatformReconciliation(unittest.TestCase):

    def test_matching_oapen_and_doab_sets_resolve_to_one_set(self):
        thoth = discovery_client({
            'OAPEN': [PUBLISHER_A, PUBLISHER_B],
            'DOAB': [PUBLISHER_B, PUBLISHER_A],
        })
        self.assertEqual(
            discover_api_publisher_ids(thoth, 'OAPEN'),
            [PUBLISHER_A, PUBLISHER_B],
        )

    def test_both_linked_platforms_are_queried_independently(self):
        thoth = discovery_client({
            'OAPEN': [PUBLISHER_A], 'DOAB': [PUBLISHER_A]})
        discover_api_publisher_ids(thoth, 'OAPEN')
        platforms = {
            call.args[1]['platform']
            for call in thoth.client.execute.call_args_list
            if 'platform' in call.args[1]
        }
        self.assertEqual(platforms, {'OAPEN', 'DOAB'})

    def test_mismatched_linked_sets_are_never_silently_unioned(self):
        thoth = discovery_client({
            'OAPEN': [PUBLISHER_A, PUBLISHER_B],
            'DOAB': [PUBLISHER_A],
        })
        with self.assertRaises(LinkedPlatformMismatchError) as raised:
            discover_api_publisher_ids(thoth, 'OAPEN')
        self.assertEqual(
            raised.exception.differing_publisher_ids, (PUBLISHER_B,))
        self.assertEqual(
            raised.exception.platforms, ('DOAB', 'OAPEN'))

    def test_linked_mismatch_is_reported_as_an_error_not_a_difference(self):
        thoth = discovery_client({
            'OAPEN': [PUBLISHER_A], 'DOAB': [PUBLISHER_B]})
        report = build_comparison_report(thoth, 'OAPEN', [PUBLISHER_A])
        self.assertEqual(report['status'], 'ERROR')
        self.assertEqual(report['apiPublisherIds'], [])
        self.assertEqual(report['apiOnly'], [])
        self.assertEqual(report['legacyOnly'], [])
        self.assertEqual(len(report['linkedPlatformIssues']), 1)
        issue = report['linkedPlatformIssues'][0]
        self.assertEqual(
            issue['issue'], 'linked_platform_publisher_set_mismatch')
        self.assertEqual(issue['platforms'], ['DOAB', 'OAPEN'])
        self.assertEqual(issue['publisherIds'], [PUBLISHER_A, PUBLISHER_B])

    def test_discovery_failure_on_one_linked_platform_fails_closed(self):
        thoth = MagicMock()
        thoth.client.execute.side_effect = [
            count_page(1),
            publisher_page([PUBLISHER_A]),
            RuntimeError('connection reset'),
        ]
        with self.assertRaises(PublisherDiscoveryError):
            discover_api_publisher_ids(thoth, 'OAPEN')


class TestComparisonReport(unittest.TestCase):

    def report(self, assignments, legacy_publisher_ids, platform='OAPEN'):
        return build_comparison_report(
            discovery_client(assignments), platform, legacy_publisher_ids)

    def test_identical_sets_produce_match(self):
        report = self.report(
            {'OAPEN': [PUBLISHER_A, PUBLISHER_B],
             'DOAB': [PUBLISHER_A, PUBLISHER_B]},
            [PUBLISHER_B, PUBLISHER_A],
        )
        self.assertEqual(report['status'], 'MATCH')
        self.assertEqual(report['legacyOnly'], [])
        self.assertEqual(report['apiOnly'], [])
        self.assertEqual(report['schemaVersion'], COMPARISON_SCHEMA_VERSION)
        self.assertEqual(report['mode'], MODE_COMPARE)
        self.assertEqual(report['disseminationPlatform'], 'OAPEN')
        self.assertEqual(report['apiPlatforms'], ['OAPEN', 'DOAB'])
        self.assertEqual(report['contractIssues'], [])
        self.assertEqual(report['linkedPlatformIssues'], [])

    def test_case_differences_are_not_reported_as_differences(self):
        report = self.report(
            {'OAPEN': [PUBLISHER_A], 'DOAB': [PUBLISHER_A]},
            [PUBLISHER_A.upper()],
        )
        self.assertEqual(report['status'], 'MATCH')

    def test_legacy_only_and_api_only_publishers_are_reported(self):
        report = self.report(
            {'OAPEN': [PUBLISHER_B, PUBLISHER_C],
             'DOAB': [PUBLISHER_B, PUBLISHER_C]},
            [PUBLISHER_A, PUBLISHER_B],
        )
        self.assertEqual(report['status'], 'DIFF')
        self.assertEqual(report['legacyOnly'], [PUBLISHER_A])
        self.assertEqual(report['apiOnly'], [PUBLISHER_C])

    def test_publisher_arrays_are_sorted_lexicographically(self):
        report = self.report(
            {'OAPEN': [PUBLISHER_C, PUBLISHER_A],
             'DOAB': [PUBLISHER_A, PUBLISHER_C]},
            [PUBLISHER_C, PUBLISHER_B, PUBLISHER_A],
        )
        for key in (
                'legacyPublisherIds', 'apiPublisherIds', 'legacyOnly',
                'apiOnly'):
            with self.subTest(key=key):
                self.assertEqual(report[key], sorted(report[key]))

    def test_reports_are_deterministic_and_free_of_timestamps(self):
        assignments = {'OAPEN': [PUBLISHER_A], 'DOAB': [PUBLISHER_A]}
        first = self.report(assignments, [PUBLISHER_A])
        second = self.report(assignments, [PUBLISHER_A])
        self.assertEqual(first, second)
        serialised = serialise_comparison_report(first)
        self.assertEqual(serialised, serialise_comparison_report(second))
        self.assertTrue(serialised.endswith('\n'))
        self.assertEqual(json.loads(serialised), first)
        for token in ('generated_at', 'generatedAt', 'timestamp', 'runId'):
            self.assertNotIn(token, serialised)

    def test_report_keys_are_stable_and_use_the_approved_vocabulary(self):
        report = self.report(
            {'OAPEN': [PUBLISHER_A], 'DOAB': [PUBLISHER_A]}, [PUBLISHER_A])
        for key in (
                'schemaVersion', 'mode', 'disseminationPlatform',
                'apiPlatforms', 'legacyPublisherIds', 'apiPublisherIds',
                'legacyOnly', 'apiOnly', 'linkedPlatformIssues',
                'contractIssues', 'status'):
            self.assertIn(key, report)
        serialised = serialise_comparison_report(report)
        self.assertEqual(
            list(json.loads(serialised)), sorted(report))

    def test_destination_classification_is_reported(self):
        report = self.report(
            {'OAPEN': [PUBLISHER_A], 'DOAB': [PUBLISHER_A]}, [PUBLISHER_A])
        self.assertEqual(report['destinationClassifications'], {
            'OAPEN': 'shared_adapter', 'DOAB': 'shared_adapter'})
        self.assertEqual(
            report['apiPlatformPublisherCounts'], {'DOAB': 1, 'OAPEN': 1})

    def test_api_zero_publishers_is_a_clean_comparison(self):
        report = self.report({'OAPEN': [], 'DOAB': []}, [PUBLISHER_A])
        self.assertEqual(report['status'], 'DIFF')
        self.assertEqual(report['apiPublisherIds'], [])
        self.assertEqual(report['legacyOnly'], [PUBLISHER_A])

    def test_discovery_failure_produces_a_sanitised_error_report(self):
        thoth = publisher_query_failure_client(RuntimeError(
            'https://user:hunter2@api.test/graphql failed; token=abcdef'))
        report = build_comparison_report(thoth, 'Crossref', [PUBLISHER_A])
        self.assertEqual(report['status'], 'ERROR')
        self.assertEqual(report['apiPublisherIds'], [])
        self.assertEqual(report['legacyPublisherIds'], [PUBLISHER_A])
        self.assertEqual(len(report['contractIssues']), 1)
        self.assertEqual(
            report['contractIssues'][0]['issue'], 'api_discovery_failed')
        serialised = serialise_comparison_report(report)
        self.assertNotIn('hunter2', serialised)
        self.assertNotIn('abcdef', serialised)

    def test_error_reports_never_present_a_reconciled_difference(self):
        thoth = MagicMock()
        thoth.client.execute.side_effect = RuntimeError('unavailable')
        report = build_comparison_report(thoth, 'Crossref', [PUBLISHER_A])
        self.assertEqual(report['status'], 'ERROR')
        self.assertEqual(report['legacyOnly'], [])
        self.assertEqual(report['apiOnly'], [])

    def test_unsupported_platform_is_an_error_without_discovery(self):
        thoth = MagicMock()
        report = build_comparison_report(thoth, 'ScienceOpen', [PUBLISHER_A])
        self.assertEqual(report['status'], 'ERROR')
        self.assertEqual(report['apiPlatforms'], [])
        self.assertEqual(
            report['contractIssues'][0]['issue'],
            'unsupported_dissemination_platform',
        )
        thoth.client.execute.assert_not_called()

    def test_unusable_legacy_publisher_configuration_is_an_error(self):
        report = self.report(
            {'OAPEN': [PUBLISHER_A], 'DOAB': [PUBLISHER_A]},
            [PUBLISHER_A, 'not-a-uuid'],
        )
        self.assertEqual(report['status'], 'ERROR')
        self.assertEqual(
            report['contractIssues'][0]['issue'],
            'legacy_publisher_id_not_a_uuid',
        )

    def test_comparison_error_helper_records_the_failure(self):
        report = comparison_report_error(
            'OAPEN', RuntimeError('reporting failed'))
        self.assertEqual(report['status'], 'ERROR')
        self.assertEqual(
            report['contractIssues'][0]['issue'], 'comparison_failed')
        self.assertIn('reporting failed', report['contractIssues'][0]['detail'])

    def test_comparison_performs_no_mutation_or_provider_call(self):
        thoth = discovery_client({'OAPEN': [PUBLISHER_A], 'DOAB': [PUBLISHER_A]})
        with patch('requests.get') as get, patch('requests.post') as post:
            build_comparison_report(thoth, 'OAPEN', [PUBLISHER_A])
        get.assert_not_called()
        post.assert_not_called()
        for call in thoth.client.execute.call_args_list:
            self.assertNotIn('mutation', call.args[0])
        for forbidden in (
                'mutation', 'replacePublisherServiceConfiguration',
                'claimDistributionJobs', 'completeDistributionJob',
                'failDistributionJob'):
            self.assertNotIn(
                forbidden, DISTRIBUTION_PLATFORM_PUBLISHERS_QUERY)
            self.assertNotIn(
                forbidden, DISTRIBUTION_PLATFORM_PUBLISHER_COUNT_QUERY)


class TestSanitisation(unittest.TestCase):

    def test_credentials_and_userinfo_are_redacted(self):
        detail = sanitise_detail(
            'https://user:hunter2@api.test/graphql token=abcdef '
            'password: s3cret api_key=zzz')
        self.assertNotIn('hunter2', detail)
        self.assertNotIn('abcdef', detail)
        self.assertNotIn('s3cret', detail)
        self.assertNotIn('zzz', detail)
        self.assertIn('[redacted]', detail)

    def test_details_are_bounded_and_single_line(self):
        detail = sanitise_detail('a\nb\tc  d ' + 'x' * 5000)
        self.assertLessEqual(len(detail), 300 + len('...(truncated)'))
        self.assertNotIn('\n', detail)
        self.assertIn('a b c d', detail)


class TestComparisonEvidenceTransport(unittest.TestCase):

    def report(self):
        return build_comparison_report(
            discovery_client({'OAPEN': [PUBLISHER_A], 'DOAB': [PUBLISHER_A]}),
            'OAPEN',
            [PUBLISHER_A],
        )

    def test_report_is_written_as_deterministic_sorted_json(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'nested' / 'publisher-comparison.json'
            report = self.report()
            write_comparison_report(path, report)
            content = path.read_text(encoding='utf-8')
            self.assertEqual(json.loads(content), report)
            self.assertEqual(content, serialise_comparison_report(report))

    def test_summary_reports_counts_and_status(self):
        summary = summarise_comparison(self.report())
        self.assertIn('- Status: `MATCH`', summary)
        self.assertIn('- Legacy publishers: `1`', summary)
        self.assertIn('- API publishers: `1`', summary)
        self.assertIn('- API platforms: `OAPEN, DOAB`', summary)

    def run_summary(self, report=None, modes=None, platform='OAPEN'):
        temporary_directory = tempfile.TemporaryDirectory()
        self.addCleanup(temporary_directory.cleanup)
        workdir = Path(temporary_directory.name)
        report_path = workdir / 'publisher-comparison.json'
        summary_path = workdir / 'step-summary'
        if report is not None:
            report_path.write_text(
                report if isinstance(report, str) else json.dumps(report),
                encoding='utf-8')
        environment = {
            **os.environ, 'GITHUB_STEP_SUMMARY': str(summary_path)}
        if modes is None:
            environment.pop('PUBLISHER_SOURCE_MODES', None)
        else:
            environment['PUBLISHER_SOURCE_MODES'] = modes
        result = subprocess.run(
            [
                sys.executable, str(ROOT / 'publisher_source.py'), 'summary',
                '--platform', platform, '--report', str(report_path),
            ],
            cwd=workdir,
            env=environment,
            check=False,
            capture_output=True,
            text=True,
        )
        summary = (
            summary_path.read_text(encoding='utf-8')
            if summary_path.exists() else '')
        return result, summary

    def test_env_mode_publishes_no_comparison_evidence(self):
        result, summary = self.run_summary()
        self.assertEqual(result.returncode, 0)
        self.assertEqual(summary, '')

    def test_compare_mode_publishes_the_report_summary(self):
        result, summary = self.run_summary(
            report=self.report(),
            modes=json.dumps({'OAPEN': 'compare'}),
        )
        self.assertEqual(result.returncode, 0)
        self.assertIn('Publisher source (OAPEN)', summary)
        self.assertIn('- Status: `MATCH`', summary)

    def test_missing_or_malformed_evidence_is_visible_but_not_fatal(self):
        for report in (None, 'not-json', '[]'):
            with self.subTest(report=report):
                result, summary = self.run_summary(
                    report=report, modes=json.dumps({'OAPEN': 'compare'}))
                self.assertEqual(result.returncode, 0)
                self.assertIn('UNAVAILABLE', summary)

    def test_malformed_configuration_does_not_fail_the_summary_step(self):
        result, summary = self.run_summary(
            report=self.report(), modes='not-json')
        self.assertEqual(result.returncode, 0)
        self.assertIn('unresolved', summary)

    def test_summary_command_returns_zero_for_api_mode(self):
        result, summary = self.run_summary(
            modes=json.dumps({'OAPEN': 'api'}))
        self.assertEqual(result.returncode, 0)
        self.assertIn('`api`', summary)

    def test_summary_is_written_to_stdout_without_a_step_summary(self):
        report = self.report()
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'publisher-comparison.json'
            write_comparison_report(path, report)
            environment = patch.dict(os.environ, {
                'PUBLISHER_SOURCE_MODES': json.dumps({'OAPEN': 'compare'})})
            environment.start()
            self.addCleanup(environment.stop)
            os.environ.pop('GITHUB_STEP_SUMMARY', None)
            from contextlib import redirect_stdout
            from io import StringIO
            stdout = StringIO()
            with redirect_stdout(stdout):
                status = main([
                    'summary', '--platform', 'OAPEN', '--report', str(path)])
        self.assertEqual(status, 0)
        self.assertIn('- Status: `MATCH`', stdout.getvalue())


class TestBulkDisseminateWorkflowTransport(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.workflow = load_yaml(BULK_WORKFLOW)

    def selection_step(self):
        return next(
            step for step in self.workflow['jobs']['obtain-new-ids']['steps']
            if step.get('id') == 'get-ids')

    def test_publisher_source_modes_are_read_centrally(self):
        step = self.selection_step()
        self.assertEqual(
            step['env']['PUBLISHER_SOURCE_MODES'],
            '${{ vars.PUBLISHER_SOURCE_MODES }}',
        )
        self.assertEqual(step['env']['ENV_PUBLISHERS'],
                         '${{ inputs.env_publishers }}')
        self.assertEqual(step['env']['ENV_EXCEPTIONS'],
                         '${{ inputs.env_exceptions }}')

    def test_reusable_workflow_inputs_are_unchanged(self):
        self.assertEqual(
            set(self.workflow['on']['workflow_call']['inputs']),
            {'platform', 'env_publishers', 'env_exceptions'},
        )

    def test_selection_writes_the_comparison_report_to_its_own_file(self):
        command = self.selection_step()['run']
        self.assertIn(
            '--comparison-report publisher-comparison.json', command)
        self.assertIn('NEW_IDS=$output', command)

    def test_comparison_evidence_is_published_separately_and_never_gating(
            self):
        steps = self.workflow['jobs']['obtain-new-ids']['steps']
        summary = next(
            step for step in steps
            if step.get('name') == 'Summarise publisher comparison')
        self.assertEqual(summary['if'], '${{ always() }}')
        self.assertTrue(summary['continue-on-error'])
        self.assertIn('publisher_source.py summary', summary['run'])
        self.assertEqual(
            summary['env']['PUBLISHER_SOURCE_MODES'],
            '${{ vars.PUBLISHER_SOURCE_MODES }}',
        )

    def test_comparison_artifact_is_retained_for_30_days(self):
        step = next(
            step for step in self.workflow['jobs']['obtain-new-ids']['steps']
            if step.get('uses', '').startswith('actions/upload-artifact'))
        self.assertEqual(step['if'], '${{ always() }}')
        self.assertTrue(step['continue-on-error'])
        self.assertEqual(step['with']['retention-days'], 30)
        self.assertIn('publisher-comparison.json', step['with']['path'])

    def test_no_credential_is_exposed_to_publisher_discovery(self):
        serialised = json.dumps(self.workflow['jobs']['obtain-new-ids'])
        for credential in (
                'secrets', 'THOTH_PAT', 'ia_s3_access', 'ia_s3_secret',
                'environment'):
            self.assertNotIn(credential, serialised)

    def test_platform_callers_still_need_no_publisher_source_input(self):
        callers = (
            'cr_bulk_disseminate.yml', 'zn_bulk_disseminate.yml',
            'gp_bulk_disseminate.yaml', 'bkci_bulk_disseminate.yaml',
            'oapen_bulk_disseminate.yaml', 'eh_bulk_disseminate.yaml',
            'jstor_bulk_disseminate.yaml', 'muse_bulk_disseminate.yaml',
            'pq_bulk_disseminate.yaml',
        )
        for filename in callers:
            with self.subTest(filename=filename):
                workflow = load_yaml(
                    ROOT / '.github' / 'workflows' / filename)
                serialised = json.dumps(workflow)
                self.assertNotIn('PUBLISHER_SOURCE_MODES', serialised)


class TestRetiredPlatformWorkflows(unittest.TestCase):
    """CUL and Figshare have no workflow and no location write-back (#101)."""

    WORKFLOWS = ROOT / '.github' / 'workflows'

    def test_retired_platform_workflows_are_absent(self):
        for filename in (
                'cul_bulk_disseminate.yml', 'fs_bulk_disseminate.yml'):
            with self.subTest(filename=filename):
                self.assertFalse((self.WORKFLOWS / filename).exists())

    def test_no_workflow_names_a_retired_platform(self):
        for path in sorted(self.WORKFLOWS.iterdir()):
            text = path.read_text()
            with self.subTest(workflow=path.name):
                for name in ("'CUL'", '"CUL"', "'Figshare'", '"Figshare"',
                             'CUL_', 'FS_ENV', 'FIGSHARE'):
                    self.assertNotIn(name, text)

    def test_location_write_back_is_routed_for_the_remaining_platforms(self):
        workflow = load_yaml(self.WORKFLOWS / 'disseminate.yml')
        expected = (
            "contains(fromJSON('[\"InternetArchive\", \"Zenodo\", "
            "\"OAPEN\"]'), inputs.platform)")
        artifact = next(
            step for step in workflow['jobs']['disseminate']['steps']
            if step.get('uses', '').startswith('actions/upload-artifact'))
        self.assertEqual(artifact['if'], expected)
        self.assertEqual(workflow['jobs']['write-locations']['if'], expected)


class TestPinnedPlatformOptionContract(unittest.TestCase):
    """The local pin must equal the pinned upstream v1.7.0 descriptors."""

    def test_expected_options_match_the_pinned_upstream_descriptors(self):
        self.assertEqual(expected_platform_options(), pinned_options())

    def test_expected_options_are_in_canonical_upstream_order(self):
        self.assertEqual(
            [option['platform'] for option in expected_platform_options()],
            list(PINNED_DISTRIBUTION_PLATFORMS),
        )

    def test_consumed_option_fields_are_exactly_the_contract_surface(self):
        self.assertEqual(
            PLATFORM_OPTION_FIELDS,
            ('platform', 'displayLabel', 'linkedGroup',
             'backCatalogueBehaviour', 'assignable'),
        )
        for option in expected_platform_options():
            self.assertEqual(
                sorted(option), sorted(PLATFORM_OPTION_FIELDS))

    def test_linked_group_is_pinned_for_oapen_and_doab_only(self):
        linked = {
            option['platform']: option['linkedGroup']
            for option in expected_platform_options()
        }
        self.assertEqual(linked['OAPEN'], 'OAPEN_DOAB')
        self.assertEqual(linked['DOAB'], 'OAPEN_DOAB')
        for platform, group in linked.items():
            if platform not in ('OAPEN', 'DOAB'):
                with self.subTest(platform=platform):
                    self.assertIsNone(group)

    def test_pull_feed_manual_and_inactive_semantics_are_pinned(self):
        pinned = {
            option['platform']: option
            for option in expected_platform_options()
        }
        self.assertEqual(
            pinned['SCIENCE_OPEN']['backCatalogueBehaviour'], 'MANUAL')
        self.assertTrue(pinned['SCIENCE_OPEN']['assignable'])
        for platform in ('OCLC_KB', 'EX_LIBRIS_KB'):
            with self.subTest(platform=platform):
                self.assertEqual(
                    pinned[platform]['backCatalogueBehaviour'], 'PULL_FEED')
                self.assertTrue(pinned[platform]['assignable'])
        self.assertEqual(
            pinned['JISC_NBK']['backCatalogueBehaviour'], 'AUTOMATIC_PUSH')
        self.assertFalse(pinned['JISC_NBK']['assignable'])

    def test_query_is_the_literal_anonymous_option_operation(self):
        self.assertIn('distributionPlatformOptions', DISTRIBUTION_PLATFORM_OPTIONS_QUERY)
        for field in PLATFORM_OPTION_FIELDS:
            with self.subTest(field=field):
                self.assertIn(field, DISTRIBUTION_PLATFORM_OPTIONS_QUERY)
        # An anonymous read: no variables, no credential, no argument.
        self.assertNotIn('$', DISTRIBUTION_PLATFORM_OPTIONS_QUERY)

    def test_option_read_sends_no_variables(self):
        thoth = MagicMock()
        thoth.client.execute.return_value = options_response(pinned_options())
        self.assertEqual(
            get_distribution_platform_options(thoth), pinned_options())
        query, variables = thoth.client.execute.call_args.args
        self.assertEqual(query, DISTRIBUTION_PLATFORM_OPTIONS_QUERY)
        self.assertEqual(variables, {})

    def test_non_list_option_payload_fails_closed(self):
        thoth = MagicMock()
        thoth.client.execute.return_value = {
            'data': {'distributionPlatformOptions': {'platform': 'OAPEN'}}}
        with self.assertRaises(ThothPublisherDiscoveryError):
            get_distribution_platform_options(thoth)


# The 15-row list that BE-05 (thoth-pub/thoth#840, section 8.2) specifies:
# the v1.7.0 rows in the same order, without the retired CUL and Figshare.
BE05_HIDDEN_PLATFORMS = ('CAMBRIDGE_UNIVERSITY_LIBRARY', 'FIGSHARE')


def be05_options():
    """Render the BE-05 contract as a live-shaped API response."""
    return [
        option for option in pinned_options()
        if option['platform'] not in BE05_HIDDEN_PLATFORMS
    ]


class TestBE05PlatformOptionContract(unittest.TestCase):
    """DIS-03B (#158): the BE-05 list is accepted beside the v1.7.0 one."""

    def issues(self, options):
        return validate_platform_options(options)

    def issue_codes(self, options):
        return sorted(issue['issue'] for issue in self.issues(options))

    def test_be05_pin_is_the_v170_pin_without_cul_and_figshare(self):
        self.assertEqual(expected_platform_options(be05=True), be05_options())
        self.assertEqual(len(expected_platform_options(be05=True)), 15)
        self.assertEqual(len(expected_platform_options()), 17)

    def test_be05_pin_keeps_jisc_visible_and_not_assignable(self):
        jisc = [
            option for option in expected_platform_options(be05=True)
            if option['platform'] == 'JISC_NBK']
        self.assertEqual(len(jisc), 1)
        self.assertIs(jisc[0]['assignable'], False)

    def test_both_lists_are_compatible(self):
        self.assertEqual(self.issues(pinned_options()), [])
        self.assertEqual(self.issues(be05_options()), [])

    def test_hiding_only_one_retired_row_is_incompatible(self):
        for hidden in BE05_HIDDEN_PLATFORMS:
            with self.subTest(hidden=hidden):
                options = [
                    option for option in pinned_options()
                    if option['platform'] != hidden]
                issues = self.issues(options)
                self.assertEqual(
                    [(issue['issue'], issue['platform']) for issue in issues],
                    [('platform_option_missing_platform', hidden)])

    def test_be05_list_missing_another_platform_is_incompatible(self):
        options = [
            option for option in be05_options()
            if option['platform'] != 'ZENODO']
        issues = self.issues(options)
        self.assertEqual(
            [(issue['issue'], issue['platform']) for issue in issues],
            [('platform_option_missing_platform', 'ZENODO')])

    def test_be05_list_with_jisc_hidden_too_is_incompatible(self):
        options = [
            option for option in be05_options()
            if option['platform'] != 'JISC_NBK']
        self.assertEqual(
            self.issue_codes(options), ['platform_option_missing_platform'])

    def test_retired_row_with_changed_descriptor_is_incompatible(self):
        for retired in BE05_HIDDEN_PLATFORMS:
            with self.subTest(retired=retired):
                options = pinned_options()
                for option in options:
                    if option['platform'] == retired:
                        option['assignable'] = False
                issues = self.issues(options)
                self.assertEqual(
                    [(issue['issue'], issue['platform']) for issue in issues],
                    [('platform_option_assignable_mismatch', retired)])

    def test_be05_list_descriptor_drift_reports_only_that_drift(self):
        options = be05_options()
        for option in options:
            if option['platform'] == 'CROSSREF':
                option['displayLabel'] = 'Crossref DOI'
        issues = self.issues(options)
        self.assertEqual(
            [(issue['issue'], issue['platform']) for issue in issues],
            [('platform_option_display_label_mismatch', 'CROSSREF')])

    def test_be05_list_out_of_order_is_incompatible(self):
        options = be05_options()
        options[0], options[1] = options[1], options[0]
        self.assertEqual(
            self.issue_codes(options), ['platform_option_order_mismatch'])

    def test_be05_list_with_an_unknown_platform_is_incompatible(self):
        options = be05_options() + [{
            'platform': 'NEW_PLATFORM',
            'displayLabel': 'New Platform',
            'linkedGroup': None,
            'backCatalogueBehaviour': 'AUTOMATIC_PUSH',
            'assignable': True,
        }]
        self.assertEqual(
            self.issue_codes(options), ['platform_option_unknown_platform'])

    def test_be05_list_with_a_duplicate_row_is_incompatible(self):
        options = be05_options() + [be05_options()[0]]
        self.assertEqual(
            self.issue_codes(options), ['platform_option_duplicate_platform'])

    def test_retired_row_with_an_unusable_platform_value_is_not_hidden(self):
        # A malformed row never counts as a returned retired row, and a row
        # whose platform is not a string never breaks the shape choice.
        options = be05_options() + [{'platform': ['FIGSHARE']}]
        self.assertEqual(
            self.issue_codes(options), ['platform_option_malformed'])

    def test_contract_error_names_both_pins(self):
        error = PlatformOptionContractError(
            validate_platform_options(be05_options()[1:]))
        self.assertIn('v1.7.0, BE-05 or OAI-01 contract', str(error))

    def test_enum_inventory_and_retired_classification_are_unchanged(self):
        self.assertEqual(
            [destination.api_platform for destination in DESTINATIONS],
            list(PINNED_DISTRIBUTION_PLATFORMS) + ['OAI_PMH'])
        for retired in BE05_HIDDEN_PLATFORMS:
            with self.subTest(retired=retired):
                self.assertEqual(
                    publisher_source.destination_for_api_platform(
                        retired).classification,
                    'deprecated')


# The 15-row list of OAI-01 (thoth-pub/thoth#1165, ADR-0004 amendment 1),
# transcribed independently of `publisher_source`: the enum loses
# ScienceOpen, CUL and Figshare and gains OAI_PMH as its last value.
OAI01_PLATFORM_OPTIONS = (
    ('INTERNET_ARCHIVE', 'Internet Archive', None, 'AUTOMATIC_PUSH', True),
    ('OAPEN', 'OAPEN', 'OAPEN_DOAB', 'AUTOMATIC_PUSH', True),
    ('DOAB', 'DOAB', 'OAPEN_DOAB', 'AUTOMATIC_PUSH', True),
    ('CROSSREF', 'Crossref', None, 'AUTOMATIC_PUSH', True),
    ('ZENODO', 'Zenodo', None, 'AUTOMATIC_PUSH', True),
    ('PROJECT_MUSE', 'Project MUSE', None, 'AUTOMATIC_PUSH', True),
    ('JSTOR', 'JSTOR', None, 'AUTOMATIC_PUSH', True),
    ('EBSCO_HOST', 'EBSCOHost', None, 'AUTOMATIC_PUSH', True),
    ('PROQUEST_EBOOK_CENTRAL', 'ProQuest Ebook Central', None,
     'AUTOMATIC_PUSH', True),
    ('GOOGLE_PLAY', 'Google Play Books', None, 'AUTOMATIC_PUSH', True),
    ('BKCI', 'Book Citation Index', None, 'AUTOMATIC_PUSH', True),
    ('OCLC_KB', 'OCLC Knowledge Base', None, 'PULL_FEED', True),
    ('EX_LIBRIS_KB', 'Ex Libris Knowledge Base', None, 'PULL_FEED', True),
    ('JISC_NBK', 'Jisc NBK', None, 'AUTOMATIC_PUSH', False),
    ('OAI_PMH', 'OAI-PMH', None, 'PULL_FEED', True),
)


def oai01_options():
    """Render the OAI-01 contract as a live-shaped API response."""
    return [
        {
            'platform': platform,
            'displayLabel': display_label,
            'linkedGroup': linked_group,
            'backCatalogueBehaviour': back_catalogue_behaviour,
            'assignable': assignable,
        }
        for (platform, display_label, linked_group,
             back_catalogue_behaviour, assignable) in OAI01_PLATFORM_OPTIONS
    ]


class TestOAI01PlatformOptionContract(unittest.TestCase):
    """The OAI-01 list is accepted beside the v1.7.0 and BE-05 ones."""

    def issues(self, options):
        return [
            (issue['issue'], issue['platform'])
            for issue in validate_platform_options(options)]

    def test_oai01_pin_matches_the_upstream_descriptors(self):
        self.assertEqual(
            expected_platform_options(oai01=True), oai01_options())
        self.assertEqual(len(expected_platform_options(oai01=True)), 15)

    def test_earlier_pins_do_not_gain_oai_pmh(self):
        self.assertEqual(expected_platform_options(), pinned_options())
        self.assertEqual(expected_platform_options(be05=True), be05_options())

    def test_all_three_lists_are_compatible(self):
        for options in (pinned_options(), be05_options(), oai01_options()):
            self.assertEqual(self.issues(options), [])

    def test_oai_pmh_beside_a_removed_platform_is_incompatible(self):
        for removed in ('SCIENCE_OPEN', 'CAMBRIDGE_UNIVERSITY_LIBRARY',
                        'FIGSHARE'):
            with self.subTest(removed=removed):
                row = [
                    option for option in pinned_options()
                    if option['platform'] == removed]
                self.assertEqual(
                    self.issues(oai01_options() + row),
                    [('platform_option_unknown_platform', removed)])

    def test_earlier_lists_with_oai_pmh_added_are_incompatible(self):
        oai_pmh = oai01_options()[-1:]
        self.assertEqual(
            self.issues(be05_options() + oai_pmh),
            [('platform_option_unknown_platform', 'SCIENCE_OPEN')])
        self.assertEqual(
            sorted(self.issues(pinned_options() + oai_pmh)),
            [('platform_option_unknown_platform',
              'CAMBRIDGE_UNIVERSITY_LIBRARY'),
             ('platform_option_unknown_platform', 'FIGSHARE'),
             ('platform_option_unknown_platform', 'SCIENCE_OPEN')])

    def test_be05_list_without_science_open_is_incompatible(self):
        # Dropping ScienceOpen without adding OAI_PMH is no pinned list.
        self.assertEqual(
            self.issues(oai01_options()[:-1]),
            [('platform_option_missing_platform', 'SCIENCE_OPEN')])

    def test_oai01_list_missing_another_platform_is_incompatible(self):
        options = [
            option for option in oai01_options()
            if option['platform'] != 'ZENODO']
        self.assertEqual(
            self.issues(options),
            [('platform_option_missing_platform', 'ZENODO')])

    def test_oai_pmh_descriptor_drift_and_order_are_checked(self):
        options = oai01_options()
        options[-1] = dict(options[-1], backCatalogueBehaviour='AUTOMATIC_PUSH')
        self.assertEqual(
            self.issues(options),
            [('platform_option_back_catalogue_behaviour_mismatch',
              'OAI_PMH')])
        reordered = oai01_options()
        reordered.insert(0, reordered.pop())
        self.assertEqual(
            self.issues(reordered),
            [('platform_option_order_mismatch', None)])

    def test_oai_pmh_is_a_pull_feed_with_no_pathway(self):
        destination = publisher_source.destination_for_api_platform('OAI_PMH')
        self.assertEqual(destination.classification, 'pull_feed')
        self.assertIsNone(destination.dissemination_platform)
        self.assertFalse(destination.supports_publisher_discovery)
        self.assertNotIn('OAI_PMH', DISSEMINATION_PLATFORMS)

    def test_discovery_mappings_are_unchanged(self):
        # Every automated pathway still maps to platforms of the OAI-01 list.
        listed = {option['platform'] for option in oai01_options()}
        for platform in DISSEMINATION_PLATFORMS:
            if publisher_source.supports_publisher_discovery(platform):
                with self.subTest(platform=platform):
                    self.assertTrue(
                        set(api_platforms_for(platform)).issubset(listed))


class TestPlatformOptionValidation(unittest.TestCase):
    """Deterministic validation of one live option response."""

    def issues(self, options):
        return validate_platform_options(options)

    def issue_codes(self, options):
        return sorted(issue['issue'] for issue in self.issues(options))

    def test_exact_contract_is_compatible(self):
        self.assertEqual(self.issues(pinned_options()), [])

    def test_missing_platform_is_incompatible(self):
        options = [
            option for option in pinned_options()
            if option['platform'] != 'ZENODO'
        ]
        self.assertIn(
            'platform_option_missing_platform', self.issue_codes(options))
        self.assertIn(
            'ZENODO',
            [issue['platform'] for issue in self.issues(options)])

    def test_extra_unknown_platform_is_incompatible(self):
        options = pinned_options() + [{
            'platform': 'NEW_PLATFORM',
            'displayLabel': 'New Platform',
            'linkedGroup': None,
            'backCatalogueBehaviour': 'AUTOMATIC_PUSH',
            'assignable': True,
        }]
        self.assertIn(
            'platform_option_unknown_platform', self.issue_codes(options))

    def test_duplicate_platform_is_incompatible(self):
        options = pinned_options()
        options.append(dict(options[0]))
        self.assertIn(
            'platform_option_duplicate_platform', self.issue_codes(options))

    def test_malformed_option_row_is_incompatible(self):
        for malformed in ('not-an-object', None, 42, []):
            with self.subTest(malformed=malformed):
                options = pinned_options() + [malformed]
                self.assertIn(
                    'platform_option_malformed',
                    self.issue_codes(options))

    def test_option_without_a_usable_platform_is_incompatible(self):
        for platform in (None, '', 7, ['OAPEN']):
            with self.subTest(platform=platform):
                options = pinned_options()
                options.append({
                    'platform': platform,
                    'displayLabel': 'Anything',
                    'linkedGroup': None,
                    'backCatalogueBehaviour': 'AUTOMATIC_PUSH',
                    'assignable': True,
                })
                self.assertIn(
                    'platform_option_malformed',
                    self.issue_codes(options))

    def test_option_missing_a_contract_field_is_incompatible(self):
        for field in PLATFORM_OPTION_FIELDS[1:]:
            with self.subTest(field=field):
                options = pinned_options()
                options[1].pop(field)
                self.assertIn(
                    'platform_option_field_missing',
                    self.issue_codes(options))

    def test_non_list_response_is_incompatible(self):
        for response in (None, {}, 'options', 3):
            with self.subTest(response=response):
                self.assertEqual(
                    self.issue_codes(response),
                    ['platform_option_response_malformed'])

    def test_display_label_drift_is_incompatible(self):
        options = options_with('OAPEN', displayLabel='OAPEN Library')
        self.assertIn(
            'platform_option_display_label_mismatch',
            self.issue_codes(options))

    def test_oapen_linked_group_drift_is_incompatible(self):
        for value in (None, 'OAPEN_ONLY'):
            with self.subTest(value=value):
                options = options_with('OAPEN', linkedGroup=value)
                self.assertIn(
                    'platform_option_linked_group_mismatch',
                    self.issue_codes(options))

    def test_doab_linked_group_drift_is_incompatible(self):
        for value in (None, 'DOAB_ONLY'):
            with self.subTest(value=value):
                options = options_with('DOAB', linkedGroup=value)
                self.assertIn(
                    'platform_option_linked_group_mismatch',
                    self.issue_codes(options))

    def test_unlinked_platform_gaining_a_group_is_incompatible(self):
        options = options_with('ZENODO', linkedGroup='OAPEN_DOAB')
        self.assertIn(
            'platform_option_linked_group_mismatch',
            self.issue_codes(options))

    def test_back_catalogue_behaviour_drift_is_incompatible(self):
        for platform, value in (
                ('SCIENCE_OPEN', 'AUTOMATIC_PUSH'),
                ('OCLC_KB', 'AUTOMATIC_PUSH'),
                ('EX_LIBRIS_KB', 'MANUAL'),
                ('OAPEN', 'MANUAL'),
                ('JISC_NBK', 'PULL_FEED')):
            with self.subTest(platform=platform, value=value):
                options = options_with(
                    platform, backCatalogueBehaviour=value)
                self.assertIn(
                    'platform_option_back_catalogue_behaviour_mismatch',
                    self.issue_codes(options))

    def test_assignable_drift_is_incompatible(self):
        for platform, value in (
                ('JISC_NBK', True), ('OAPEN', False), ('DOAB', False),
                ('OCLC_KB', False)):
            with self.subTest(platform=platform, value=value):
                options = options_with(platform, assignable=value)
                self.assertIn(
                    'platform_option_assignable_mismatch',
                    self.issue_codes(options))

    def test_non_boolean_assignable_is_never_a_truthy_match(self):
        for value in ('true', 1, 'yes'):
            with self.subTest(value=value):
                options = options_with('OAPEN', assignable=value)
                self.assertIn(
                    'platform_option_assignable_mismatch',
                    self.issue_codes(options))

    def test_canonical_order_drift_is_incompatible(self):
        options = pinned_options()
        options[1], options[2] = options[2], options[1]
        self.assertIn(
            'platform_option_order_mismatch', self.issue_codes(options))

    def test_order_is_not_reported_alongside_an_inexact_inventory(self):
        options = [
            option for option in pinned_options()
            if option['platform'] != 'ZENODO'
        ]
        self.assertNotIn(
            'platform_option_order_mismatch', self.issue_codes(options))

    def test_issues_are_deterministic(self):
        options = options_with('OAPEN', displayLabel='Drift', assignable=False)
        options = [
            option for option in options if option['platform'] != 'BKCI']
        first = validate_platform_options(options)
        second = validate_platform_options(options)
        self.assertEqual(first, second)
        self.assertEqual(
            json.dumps(first, sort_keys=True),
            json.dumps(second, sort_keys=True),
        )

    def test_query_failure_is_itself_a_contract_issue(self):
        thoth = MagicMock()
        thoth.client.execute.side_effect = RuntimeError('endpoint unavailable')
        issues = validate_platform_option_contract(thoth)
        self.assertEqual(
            [issue['issue'] for issue in issues],
            ['platform_option_query_failed'],
        )

    def test_query_failure_detail_is_sanitised(self):
        thoth = MagicMock()
        thoth.client.execute.side_effect = RuntimeError(
            'Authorization: Bearer SECRET_VALUE rejected')
        issues = validate_platform_option_contract(thoth)
        self.assertNotIn('SECRET_VALUE', json.dumps(issues))

    def test_a_compatible_live_contract_reports_no_issue(self):
        thoth = discovery_client({})
        self.assertEqual(validate_platform_option_contract(thoth), [])


class TestApiModeContractGating(unittest.TestCase):
    """API publisher authority is accepted only on a compatible contract."""

    def test_contract_is_validated_before_any_publisher_paging(self):
        thoth = discovery_client(
            {'CROSSREF': [PUBLISHER_A]},
            options=options_with('OAPEN', linkedGroup=None))
        with self.assertRaises(PlatformOptionContractError):
            discover_api_publisher_ids(thoth, 'Crossref')
        queries = [
            call.args[0] for call in thoth.client.execute.call_args_list]
        self.assertEqual(queries, [DISTRIBUTION_PLATFORM_OPTIONS_QUERY])

    def test_contract_failure_is_a_publisher_discovery_error(self):
        thoth = discovery_client(
            {'CROSSREF': []}, options=pinned_options()[:-1])
        with self.assertRaises(PublisherDiscoveryError) as raised:
            discover_api_publisher_ids(thoth, 'Crossref')
        self.assertTrue(raised.exception.issues)

    def test_unreadable_contract_fails_closed(self):
        thoth = discovery_client(
            {'CROSSREF': [PUBLISHER_A]},
            options_error=RuntimeError('endpoint unavailable'))
        with self.assertRaises(PlatformOptionContractError):
            discover_api_publisher_ids(thoth, 'Crossref')

    def test_compatible_contract_allows_reconciled_discovery(self):
        thoth = discovery_client({'CROSSREF': [PUBLISHER_A, PUBLISHER_B]})
        self.assertEqual(
            discover_api_publisher_ids(thoth, 'Crossref'),
            [PUBLISHER_A, PUBLISHER_B],
        )

    def test_linked_platform_equality_still_runs_after_validation(self):
        thoth = discovery_client({
            'OAPEN': [PUBLISHER_A, PUBLISHER_B], 'DOAB': [PUBLISHER_A]})
        with self.assertRaises(LinkedPlatformMismatchError):
            discover_api_publisher_ids(thoth, 'OAPEN')

    def test_contract_error_message_is_bounded_and_sanitised(self):
        thoth = discovery_client(
            {'CROSSREF': []},
            options_error=RuntimeError(
                'Authorization: Bearer SECRET_VALUE ' + 'x' * 2000))
        with self.assertRaises(PlatformOptionContractError) as raised:
            discover_api_publisher_ids(thoth, 'Crossref')
        message = str(raised.exception)
        self.assertNotIn('SECRET_VALUE', message)
        self.assertNotIn('\n', message)
        self.assertLess(len(message), 600)


class TestCompareModeContractGating(unittest.TestCase):
    """Comparison evidence is only valid on a compatible contract."""

    def report(self, options=None, options_error=None,
               assignments=None, legacy=None):
        assignments = (
            {'OAPEN': [PUBLISHER_A], 'DOAB': [PUBLISHER_A]}
            if assignments is None else assignments)
        thoth = discovery_client(
            assignments, options=options, options_error=options_error)
        report = build_comparison_report(
            thoth, 'OAPEN',
            [PUBLISHER_A] if legacy is None else legacy)
        return thoth, report

    def test_compatible_contract_is_recorded_and_compared(self):
        _, report = self.report()
        self.assertTrue(report['platformContractValidated'])
        self.assertEqual(report['status'], 'MATCH')

    def test_matching_publishers_cannot_match_on_a_broken_contract(self):
        _, report = self.report(
            options=options_with('OAPEN', linkedGroup=None))
        self.assertEqual(report['status'], 'ERROR')
        self.assertFalse(report['platformContractValidated'])
        self.assertEqual(report['apiPublisherIds'], [])
        self.assertEqual(report['legacyOnly'], [])
        self.assertEqual(report['apiOnly'], [])
        self.assertIn(
            'platform_option_linked_group_mismatch',
            [issue['issue'] for issue in report['contractIssues']],
        )

    def test_incompatible_contract_skips_publisher_discovery(self):
        thoth, report = self.report(options=pinned_options()[:-1])
        self.assertEqual(report['status'], 'ERROR')
        queries = [
            call.args[0] for call in thoth.client.execute.call_args_list]
        self.assertEqual(queries, [DISTRIBUTION_PLATFORM_OPTIONS_QUERY])
        self.assertEqual(report['apiPlatformPublisherCounts'], {})

    def test_every_drift_class_becomes_a_deterministic_contract_issue(self):
        for options, expected in (
                (options_with('OAPEN', displayLabel='Drift'),
                 'platform_option_display_label_mismatch'),
                (options_with('DOAB', linkedGroup=None),
                 'platform_option_linked_group_mismatch'),
                (options_with('SCIENCE_OPEN',
                              backCatalogueBehaviour='AUTOMATIC_PUSH'),
                 'platform_option_back_catalogue_behaviour_mismatch'),
                (options_with('JISC_NBK', assignable=True),
                 'platform_option_assignable_mismatch'),
                (pinned_options()[:-1],
                 'platform_option_missing_platform')):
            with self.subTest(expected=expected):
                _, report = self.report(options=options)
                self.assertEqual(report['status'], 'ERROR')
                self.assertIn(
                    expected,
                    [issue['issue'] for issue in report['contractIssues']],
                )

    def test_unreadable_contract_is_an_error_not_a_clean_comparison(self):
        _, report = self.report(
            options_error=RuntimeError('endpoint unavailable'))
        self.assertEqual(report['status'], 'ERROR')
        self.assertIn(
            'platform_option_query_failed',
            [issue['issue'] for issue in report['contractIssues']],
        )

    def test_contract_error_evidence_is_serialisable_and_stable(self):
        _, first = self.report(options=options_with('OAPEN', linkedGroup=None))
        _, second = self.report(
            options=options_with('OAPEN', linkedGroup=None))
        self.assertEqual(
            serialise_comparison_report(first),
            serialise_comparison_report(second),
        )

    def test_summary_states_the_contract_outcome(self):
        _, valid = self.report()
        _, broken = self.report(options=options_with('DOAB', linkedGroup=None))
        self.assertIn(
            '- Platform-option contract: `validated`',
            summarise_comparison(valid))
        self.assertIn(
            '- Platform-option contract: `not validated`',
            summarise_comparison(broken))


class TestCredentialRedaction(unittest.TestCase):
    """No credential form may survive into any diagnostic evidence."""

    SECRET = 'SECRET_VALUE'

    AUTHORIZATION_FORMS = (
        'Authorization: Bearer SECRET_VALUE',
        'authorization: bearer SECRET_VALUE',
        'AUTHORIZATION: BEARER SECRET_VALUE',
        'Authorization=Bearer SECRET_VALUE',
        'authorization=bearer SECRET_VALUE',
        'Authorization: Basic SECRET_VALUE',
        'authorization: basic SECRET_VALUE',
        'AuThOrIzAtIoN : BeArEr SECRET_VALUE',
        "{'Authorization': 'Bearer SECRET_VALUE'}",
        'proxy-authorization: Bearer SECRET_VALUE',
        'Authorization:\nBearer SECRET_VALUE',
        'Bearer SECRET_VALUE',
    )

    OTHER_FORMS = (
        'token=SECRET_VALUE',
        'Token: SECRET_VALUE',
        'secret: SECRET_VALUE',
        'password=SECRET_VALUE',
        'passwd: SECRET_VALUE',
        'api_key=SECRET_VALUE',
        'api-key: SECRET_VALUE',
        'X-Api-Key: SECRET_VALUE',
        'access_key=SECRET_VALUE',
        'access-key: SECRET_VALUE',
        'https://user:SECRET_VALUE@api.test/graphql',
    )

    def test_authorization_credentials_never_survive_sanitisation(self):
        for form in self.AUTHORIZATION_FORMS:
            with self.subTest(form=form):
                detail = sanitise_detail(form)
                self.assertNotIn(self.SECRET, detail)
                self.assertIn('[redacted]', detail)

    def test_other_credential_forms_never_survive_sanitisation(self):
        for form in self.OTHER_FORMS:
            with self.subTest(form=form):
                detail = sanitise_detail(form)
                self.assertNotIn(self.SECRET, detail)
                self.assertIn('[redacted]', detail)

    def test_sanitised_details_stay_bounded_single_line_and_useful(self):
        detail = sanitise_detail(
            'ThothGraphQLTransportError: request failed\nAuthorization: '
            'Bearer SECRET_VALUE\n' + 'x' * 5000)
        self.assertNotIn(self.SECRET, detail)
        self.assertNotIn('\n', detail)
        self.assertLessEqual(
            len(detail), 300 + len('...(truncated)'))
        self.assertIn('ThothGraphQLTransportError', detail)

    def test_non_credential_diagnostics_are_preserved(self):
        detail = sanitise_detail(
            'HTTP 503 while reading distributionPlatformOptions')
        self.assertEqual(
            detail, 'HTTP 503 while reading distributionPlatformOptions')

    def _leaking_report(self, form):
        thoth = discovery_client({}, options_error=RuntimeError(form))
        return build_comparison_report(thoth, 'Crossref', [PUBLISHER_A])

    def test_secret_never_survives_in_serialised_comparison_evidence(self):
        for form in self.AUTHORIZATION_FORMS + self.OTHER_FORMS:
            with self.subTest(form=form):
                report = self._leaking_report(form)
                self.assertEqual(report['status'], 'ERROR')
                self.assertTrue(report['contractIssues'])
                self.assertNotIn(
                    self.SECRET, serialise_comparison_report(report))
                self.assertNotIn(
                    self.SECRET, json.dumps(report['contractIssues']))

    def test_secret_never_survives_in_the_human_summary(self):
        for form in self.AUTHORIZATION_FORMS + self.OTHER_FORMS:
            with self.subTest(form=form):
                summary = summarise_comparison(self._leaking_report(form))
                self.assertNotIn(self.SECRET, summary)

    def test_secret_never_survives_a_comparison_wrapper_failure(self):
        for form in self.AUTHORIZATION_FORMS:
            with self.subTest(form=form):
                report = comparison_report_error(
                    'Crossref', RuntimeError(form))
                self.assertNotIn(
                    self.SECRET, serialise_comparison_report(report))
                self.assertNotIn(
                    self.SECRET, summarise_comparison(report))

    def test_secret_never_survives_an_api_mode_failure_message(self):
        for form in self.AUTHORIZATION_FORMS:
            with self.subTest(form=form):
                thoth = discovery_client(
                    {'CROSSREF': []}, options_error=RuntimeError(form))
                with self.assertRaises(PlatformOptionContractError) as raised:
                    discover_api_publisher_ids(thoth, 'Crossref')
                self.assertNotIn(self.SECRET, str(raised.exception))
                self.assertNotIn(
                    self.SECRET, json.dumps(raised.exception.issues))


if __name__ == '__main__':
    unittest.main()
