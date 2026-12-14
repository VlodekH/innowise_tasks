import re

import streamlit as st
from snowflake.snowpark.context import get_active_session


st.set_page_config(page_title="Snowflake DB Clone Tool", page_icon="🧩")
st.title("🧩 Snowflake DB Clone Tool")
st.caption("Zero-Copy Database Cloning & RBAC Automation")

session = get_active_session()
IDENTIFIER_RE = re.compile(r"^[A-Z_][A-Z0-9_$]*$")
FUTURE_OBJECT_TYPES = {
    "SCHEMA": "SCHEMAS",
    "TABLE": "TABLES",
    "VIEW": "VIEWS",
    "MATERIALIZED_VIEW": "MATERIALIZED VIEWS",
    "EXTERNAL_TABLE": "EXTERNAL TABLES",
    "DYNAMIC_TABLE": "DYNAMIC TABLES",
    "EVENT_TABLE": "EVENT TABLES",
    "ICEBERG_TABLE": "ICEBERG TABLES",
    "STAGE": "STAGES",
    "FILE_FORMAT": "FILE FORMATS",
    "STREAM": "STREAMS",
    "PROCEDURE": "PROCEDURES",
    "FUNCTION": "FUNCTIONS",
    "SEQUENCE": "SEQUENCES",
    "TASK": "TASKS",
    "PIPE": "PIPES",
    "ALERT": "ALERTS",
    "SECRET": "SECRETS",
}


def is_valid_identifier(value: str) -> bool:
    return bool(IDENTIFIER_RE.fullmatch(value))


def quote_identifier(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


def format_identifier(value: str) -> str:
    return value if is_valid_identifier(value) else quote_identifier(value)


def find_database(db_name: str):
    rows = session.sql(f"SHOW DATABASES LIKE '{db_name}'").collect()
    return next((row for row in rows if row["name"].upper() == db_name), None)


def build_sql_statements(
    target_db: str,
    source_db: str,
    owner_role: str,
    readonly_role: str,
    inherited_future_revokes: list[str],
) -> list[str]:
    owner_sql = format_identifier(owner_role)
    readonly_sql = format_identifier(readonly_role)
    statements = [
        f"DROP DATABASE IF EXISTS {target_db};",
        f"CREATE DATABASE {target_db} CLONE {source_db} INCLUDE INTERNAL STAGES;",
    ]
    statements[2:2] = inherited_future_revokes

    for object_type in ("SCHEMAS", "TABLES", "VIEWS", "STAGES", "FILE FORMATS", "STREAMS", "PROCEDURES"):
        statements.append(
            f"GRANT OWNERSHIP ON ALL {object_type} IN DATABASE {target_db} "
            f"TO ROLE {owner_sql} COPY CURRENT GRANTS;"
        )

    for object_type in (
        "SCHEMAS", "TABLES", "VIEWS", "STAGES", "FILE FORMATS", "STREAMS", "PROCEDURES"
    ):
        statements.append(
            f"GRANT OWNERSHIP ON FUTURE {object_type} IN DATABASE {target_db} TO ROLE {owner_sql};"
        )

    statements.extend([
        f"GRANT USAGE ON DATABASE {target_db} TO ROLE {readonly_sql};",
        f"GRANT USAGE ON ALL SCHEMAS IN DATABASE {target_db} TO ROLE {readonly_sql};",
        f"GRANT SELECT ON ALL TABLES IN DATABASE {target_db} TO ROLE {readonly_sql};",
        f"GRANT SELECT ON ALL VIEWS IN DATABASE {target_db} TO ROLE {readonly_sql};",
        f"GRANT USAGE ON FUTURE SCHEMAS IN DATABASE {target_db} TO ROLE {readonly_sql};",
        f"GRANT SELECT ON FUTURE TABLES IN DATABASE {target_db} TO ROLE {readonly_sql};",
        f"GRANT SELECT ON FUTURE VIEWS IN DATABASE {target_db} TO ROLE {readonly_sql};",
    ])
    # Transfer database ownership last and keep the grants configured above.
    statements.append(
        f"GRANT OWNERSHIP ON DATABASE {target_db} TO ROLE {owner_sql} COPY CURRENT GRANTS;"
    )
    return statements


def collect_inherited_future_revokes(source_db: str, target_db: str) -> list[str]:
    revokes = []
    unsupported = set()

    def add_revokes(rows, target_scope: str):
        for row in rows:
            details = {str(key).lower(): value for key, value in row.as_dict().items()}
            object_name = (
                details.get("grant_on") or details.get("granted_on") or ""
            ).upper().replace(" ", "_")
            grantee_type = (
                details.get("grant_to") or details.get("granted_to") or ""
            ).upper()
            privilege = (details.get("privilege") or "").upper()
            grantee = details.get("grantee_name") or ""
            object_plural = FUTURE_OBJECT_TYPES.get(object_name)

            if not object_plural or not privilege or not grantee:
                unsupported.add(object_name or "unknown object type")
                continue

            if grantee_type == "ROLE":
                recipient = f"ROLE {quote_identifier(grantee)}"
            elif grantee_type == "DATABASE_ROLE":
                role_name = grantee.split(".")[-1].strip('"')
                recipient = f"DATABASE ROLE {target_db}.{format_identifier(role_name)}"
            else:
                unsupported.add(f"{object_name} granted to {grantee_type or 'unknown grantee'}")
                continue

            revokes.append(
                f"REVOKE {privilege} ON FUTURE {object_plural} "
                f"IN {target_scope} FROM {recipient};"
            )

    add_revokes(
        session.sql(f"SHOW FUTURE GRANTS IN DATABASE {source_db}").collect(),
        f"DATABASE {target_db}",
    )
    schemas = session.sql(f"SHOW SCHEMAS IN DATABASE {source_db}").collect()
    for row in schemas:
        schema_name = row["name"]
        if schema_name.upper() == "INFORMATION_SCHEMA":
            continue
        schema_sql = format_identifier(schema_name)
        add_revokes(
            session.sql(
                f"SHOW FUTURE GRANTS IN SCHEMA {source_db}.{schema_sql}"
            ).collect(),
            f"SCHEMA {target_db}.{schema_sql}",
        )

    if unsupported:
        raise ValueError(
            "Cannot safely clear inherited future grants for: "
            + ", ".join(sorted(unsupported))
        )
    return list(dict.fromkeys(revokes))


# Load roles dynamically via SHOW ROLES
try:
    available_roles = sorted(row["name"] for row in session.sql("SHOW ROLES").collect())
except Exception as exc:
    st.error(f"Could not load roles: {exc}")
    st.stop()

if not available_roles:
    st.error("No roles are visible to the current session.")
    st.stop()

default_owner_idx = (
    available_roles.index("DEVELOPMENT") if "DEVELOPMENT" in available_roles else 0
)

# Interactive Configuration UI
col1, col2 = st.columns(2)
with col1:
    target_db = st.text_input("Target DB name", "NYC_TAXI_DWH_DEV").strip().upper()
    owner_role = st.selectbox("Owner role", available_roles, index=default_owner_idx)
with col2:
    source_db = st.text_input("Clone from DB", "NYC_TAXI_DWH").strip().upper()
    readonly_role = st.text_input("Read-only role", "READ_ONLY_ROLE").strip().upper()

# Input Validation
if not target_db or not source_db or not readonly_role:
    st.error("Target DB name, Clone from DB, and Read-only role cannot be empty.")
    st.stop()

if not all(is_valid_identifier(v) for v in (target_db, source_db, readonly_role)):
    st.error(
        "Use valid Snowflake identifiers: letters, digits, underscores, or '$', "
        "starting with a letter or underscore."
    )
    st.stop()

if target_db == source_db:
    st.error("Target DB and Clone from DB must be different (self-cloning is not allowed).")
    st.stop()

if readonly_role not in available_roles:
    st.error(f"Role '{readonly_role}' does not exist or is not visible to the current session.")
    st.stop()

# Pre-Execution Safety Check
try:
    source_info = find_database(source_db)
    existing_target = find_database(target_db)
except Exception as exc:
    st.error(f"Could not inspect databases: {exc}")
    st.stop()

if not source_info:
    st.error(f"Source database '{source_db}' does not exist or is not visible.")
    st.stop()

if existing_target:
    st.warning(
        f"Database **{target_db}** already exists (current owner: **{existing_target['owner']}**). "
        f"Clicking **Execute SQL** will permanently drop and recreate it."
    )

# Live SQL Preview
try:
    inherited_future_revokes = collect_inherited_future_revokes(source_db, target_db)
    sql_statements = build_sql_statements(
        target_db,
        source_db,
        owner_role,
        readonly_role,
        inherited_future_revokes,
    )
except Exception as exc:
    st.error(f"Could not prepare future-grant cleanup: {exc}")
    st.stop()

st.info(
    "Inherited future grants are removed from the clone before new ones are applied. "
    "Current grants on existing objects are preserved as required by COPY CURRENT GRANTS."
)
st.caption(
    "The executing role needs CREATE DATABASE and account-level MANAGE GRANTS, "
    "the required privileges to clone source objects, and OWNERSHIP on an existing target database."
)
st.subheader("SQL Preview")
st.code("\n".join(sql_statements), language="sql")

# Execution
if st.button("Execute SQL", type="primary"):
    try:
        with st.spinner(f"Cloning {source_db} to {target_db} and applying RBAC grants..."):
            for stmt in sql_statements:
                session.sql(stmt).collect()
        st.success(
            f"Successfully cloned **{source_db}** to **{target_db}**. "
            f"Ownership assigned to **{owner_role}** and read-only access granted to **{readonly_role}**."
        )
    except Exception as exc:
        st.error(f"Execution failed: {exc}")
