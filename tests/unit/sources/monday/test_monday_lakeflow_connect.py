from databricks.labs.community_connector.sources.monday.monday import MondayLakeflowConnect
from tests.unit.sources.test_suite import LakeflowConnectTests


class TestMondayConnector(LakeflowConnectTests):
    """Generic-suite tests for the Monday.com connector.

    There is no simulator spec for Monday yet, so the harness defaults to
    LIVE mode (real GraphQL calls against api.monday.com). Supply a real
    token at run time and run only this directory, e.g.::

        CONNECTOR_TEST_MODE=live \\
        CONNECTOR_TEST_CONFIG_JSON='{"api_token": "<token>"}' \\
        pytest tests/unit/sources/monday/ -v

    ``replay_config`` below is a stand-in shape used only if the suite is
    invoked without live credentials; the real calls require a valid token.
    """

    connector_class = MondayLakeflowConnect
    replay_config = {"api_token": "simulator-fake-token"}
    # Keep live runs bounded; Monday bills per query complexity.
    sample_records = 50
