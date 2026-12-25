"""Data quality test suites generated from data_platform/contracts and run by OpenMetadata.

``python -m data_platform.metadata.openmetadata.data_quality`` runs one suite per contracted table.
"""

from __future__ import annotations

import os
from typing import Any

from metadata.workflow.data_quality import TestSuiteWorkflow

from data_platform.contracts import all_contracts
from data_platform.metadata.openmetadata.governance import SERVICE, table_fqn


def test_cases(contract: dict[str, Any]) -> list[dict[str, Any]]:
    """Checks a contract implies: exact column set, required values, key and label domains."""
    table = contract["table"].replace(".", "_")

    def case(definition: str, column: str | None = None, **parameters: str) -> dict[str, Any]:
        name = "_".join(filter(None, [table, column, definition]))
        result: dict[str, Any] = {"name": name, "testDefinitionName": definition}
        if column:
            result["columnName"] = column
        if parameters:
            result["parameterValues"] = [{"name": k, "value": v} for k, v in parameters.items()]
        return result

    names = ",".join(column["name"] for column in contract["columns"])
    cases = [case("tableColumnToMatchSet", columnNames=names)]
    for column in contract["columns"]:
        name, role = column["name"], column.get("role")
        if not column.get("nullable", True):
            cases.append(case("columnValuesToBeNotNull", name))
        if role == "key":
            cases.append(case("columnValuesToBeUnique", name))
        if role == "target":
            cases.append(case("columnValuesToBeInSet", name, allowedValues="[0, 1]"))
    return cases


def workflow_config(contract: dict[str, Any]) -> dict[str, Any]:
    return {
        "source": {
            "type": "TestSuite",
            "serviceName": SERVICE,
            "sourceConfig": {
                "config": {"type": "TestSuite", "entityFullyQualifiedName": table_fqn(contract)}
            },
        },
        "processor": {
            "type": "orm-test-runner",
            "config": {"forceUpdate": True, "testCases": test_cases(contract)},
        },
        "sink": {"type": "metadata-rest", "config": {}},
        "workflowConfig": {
            "openMetadataServerConfig": {
                "hostPort": os.environ["OPENMETADATA_HOST_PORT"],
                "authProvider": "openmetadata",
                "securityConfig": {"jwtToken": os.environ["OPENMETADATA_JWT_TOKEN"]},
            }
        },
    }


def main() -> None:
    for contract in all_contracts():
        workflow = TestSuiteWorkflow.create(workflow_config(contract))
        try:
            workflow.execute()
            workflow.raise_from_status()
        finally:
            workflow.stop()


if __name__ == "__main__":
    main()
