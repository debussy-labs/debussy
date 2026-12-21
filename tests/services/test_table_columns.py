from debussy.core.contracts.table import Table


def get_example_table():
    table_dict = {
        "type_system": "bigquery",
        "fields": [
            {
                "name": "user_id",
                "description": "id of the user",
                "data_type": "STRING",
                "constraint": "REQUIRED",
            },
            {
                "name": "user_email",
                "description": "email of the user",
                "data_type": "STRING",
                "constraint": "REQUIRED",
            },
            {
                "name": "user_addresses",
                "description": "home and work addresses of the user",
                "data_type": "RECORD",
                "constraint": "REPEATED",
                "fields": [
                    {"name": "home", "data_type": "STRING"},
                    {"name": "work", "data_type": "STRING"},
                ],
            },
        ],
    }
    return Table.load_from_dict(table_dict)


def test_table_columns():
    table = get_example_table()
    expected_schema = [
        {
            "name": "user_id",
            "description": "id of the user",
            "type": "VARCHAR",
            "mode": "REQUIRED",
            "policy_tags": {"names": []},  # defaults to empty list
            "fields": None,  # defaults do None
        },
        {
            "name": "user_email",
            "description": "email of the user",
            "type": "VARCHAR",
            "mode": "REQUIRED",
            "policy_tags": {"names": []},
            "fields": None,
        },
        {
            "name": "user_addresses",
            "description": "home and work addresses of the user",
            "type": "ROW",
            "mode": "REPEATED",
            "policy_tags": {"names": []},
            "fields": [
                {
                    "name": "home",
                    "description": None,  # defaults do None
                    "type": "VARCHAR",
                    "mode": None,  # defaults do None
                    "fields": None,
                    "policy_tags": {"names": []},
                },
                {
                    "name": "work",
                    "description": None,
                    "type": "VARCHAR",
                    "mode": None,
                    "fields": None,
                    "policy_tags": {"names": []},
                },
            ],
        },
    ]
    schema = table.columns()
    # print(schema)
    assert schema == expected_schema
