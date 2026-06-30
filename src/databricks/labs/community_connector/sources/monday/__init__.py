"""Monday.com source connector."""

from databricks.labs.community_connector.sources.monday.monday import MondayLakeflowConnect

from databricks.labs.community_connector.sparkpds import LakeflowSource


class MondayDataSource(LakeflowSource):
    _lakeflow_connect_cls = MondayLakeflowConnect
    # Kept as the default "lakeflow_connect" format for now so existing
    # pipelines keep working (matches the other connectors in this repo).
    # _format_name = "monday"


__all__ = [
    "MondayLakeflowConnect",
    "MondayDataSource",
]
