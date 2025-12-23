"""Stream type classes for tap-childstreamtest."""

from __future__ import annotations
import typing as t

from singer_sdk import typing as th
from singer_sdk.helpers import types
from singer_sdk.helpers.types import Context  # JSON Schema typing helpers

from tap_childstreamtest.client import ChildStreamTestStream

from tap_childstreamtest.repository import data


class GroupsStream(ChildStreamTestStream):
    """Define custom stream."""

    name = "groups"
    primary_keys = ("id",)
    replication_key = "modified"
    schema = th.PropertiesList(
        th.Property("name", th.StringType),
        th.Property("id", th.StringType),
        th.Property("modified", th.DateTimeType),
    ).to_dict()

    # def get_child_context(self, record: types.Record, context: types.Context | None) -> types.Context | None:
    #     return {
    #         "groupId": record["id"]
    #     }

    def generate_child_contexts(self, record: types.Record, context: types.Context | None) -> t.Iterable[types.Context | None]:
        users, service_accounts = data["groups"][record["id"]]["users"], data["groups"][record["id"]]["serviceAccounts"]
        yield {"users": users, "service_accounts": service_accounts}

    def get_records(self, context: Context | None) -> t.Iterable[dict]:
        for group in data["groups"].values():
            yield {
                "name": group["name"],
                "id": group["id"],
                "modified": group["modified"]
            }

class UsersStream(ChildStreamTestStream):
    """Define custom stream."""

    name = "users"
    primary_keys = ("id",)
    replication_key = None
    parent_stream_type = GroupsStream
    state_partitioning_keys = []
    # Optionally, you may also use `schema_filepath` in place of `schema`:
    # schema_filepath = SCHEMAS_DIR / "users.json"  # noqa: ERA001
    schema = th.PropertiesList(
        th.Property("name", th.StringType),
        th.Property(
            "id",
            th.StringType,
            description="The user's system ID",
        ),
        th.Property(
            "age",
            th.IntegerType,
            description="The user's age in years",
        ),
        th.Property(
            "email",
            th.StringType,
            description="The user's email address",
        ),
        th.Property("street", th.StringType),
        th.Property("city", th.StringType),
        th.Property(
            "state",
            th.StringType,
            description="State name in ISO 3166-2 format",
        ),
        th.Property("zip", th.StringType),
    ).to_dict()

    def get_records(self, context: Context | None) -> t.Iterable[dict]:
        users = context["users"]
        for user in users:
            yield {
                "name": user["name"],
                "id": user["id"],
                "age": user["age"],
                "email": user["email"],
                "street": user["street"],
            }


class ServiceAccountsStream(ChildStreamTestStream):
    """Define custom stream."""

    name = "service_accounts"
    primary_keys = ("id",)
    replication_key = None
    parent_stream_type = GroupsStream
    state_partitioning_keys = []
    schema = th.PropertiesList(
        th.Property(
            "id",
            th.StringType,
            description="The service account's system ID",
        ),
        th.Property("name", th.StringType),
        th.Property(
            "email",
            th.StringType,
            description="The service account's email address",
        ),
    ).to_dict()

    def get_records(self, context: Context | None) -> t.Iterable[dict]:
        service_accounts = context["service_accounts"]
        for service_account in service_accounts:
            yield {
                "id": service_account["id"],
                "name": service_account["name"],
                "email": service_account["email"],
            }

