#!/usr/bin/env python3
"""
Generate Cleansed dbt Models from Snowflake Schemas

Creates cleansed dbt model files by querying Snowflake for table schemas.
Automatically handles timestamp conversions, date-only detection, and incremental
model configuration. Ideal for generating models from Fivetran or other ETL sources.

Usage Examples:
# Create all models in a schema
dotenv run python3 generate_cleansed_models.py --schema my_schema

# Create one specific model
dotenv run python3 generate_cleansed_models.py --schema my_schema --tables users

# Update multiple existing models
dotenv run python3 generate_cleansed_models.py --schema my_schema --tables users orders products --update

# Bulk update all models (detect changes)
dotenv run python3 generate_cleansed_models.py --schema my_schema --update
"""

import os
import sys
import argparse
import re
from pathlib import Path
from typing import Dict, Set, List, Tuple
import snowflake.connector
from snowflake.connector import DictCursor

def get_snowflake_connection(schema=None):
    """
    Create a Snowflake connection using environment variables.
    Uses the same credentials as 'dotenv run poetry run dbt'.
    
    Args:
        schema: Optional schema to connect to (default: None)
    """
    snowflake_user = os.getenv('SNOWFLAKE_USER')
    
    if not snowflake_user:
        print(f"❌ SNOWFLAKE_USER environment variable not set")
        print("\nPlease run this script with dotenv:")
        print("  dotenv run python3 generate_cleansed_models.py")
        sys.exit(1)
    
    try:
        print(f"🔐 Authenticating as: {snowflake_user}")
        
        # Get connection parameters from environment variables
        snowflake_account = os.getenv('SNOWFLAKE_ACCOUNT')
        snowflake_warehouse = os.getenv('SNOWFLAKE_WAREHOUSE')
        snowflake_database = os.getenv('SNOWFLAKE_DATABASE')
        snowflake_role = os.getenv('SNOWFLAKE_ROLE')
        
        if not all([snowflake_account, snowflake_warehouse, snowflake_database, snowflake_role]):
            print("❌ Missing required Snowflake environment variables:")
            print("   Required: SNOWFLAKE_ACCOUNT, SNOWFLAKE_WAREHOUSE, SNOWFLAKE_DATABASE, SNOWFLAKE_ROLE")
            sys.exit(1)
        
        conn_params = {
            'user': snowflake_user,
            'account': snowflake_account,
            'authenticator': 'externalbrowser',
            'warehouse': snowflake_warehouse,
            'database': snowflake_database,
            'role': snowflake_role
        }
        if schema:
            conn_params['schema'] = schema
        
        conn = snowflake.connector.connect(**conn_params)
        return conn
    except Exception as e:
        print(f"❌ Failed to connect to Snowflake: {e}")
        print("\nMake sure you have:")
        print("1. Run with: dotenv run python3 generate_cleansed_models.py")
        print("2. Required environment variables set in your .env file:")
        print("   - SNOWFLAKE_USER")
        print("   - SNOWFLAKE_ACCOUNT")
        print("   - SNOWFLAKE_WAREHOUSE")
        print("   - SNOWFLAKE_DATABASE")
        print("   - SNOWFLAKE_ROLE")
        print("3. Snowflake CLI configured for browser authentication")
        sys.exit(1)

def get_schema_tables(conn, schema):
    """
    Get all tables from a Snowflake schema.
    
    Args:
        conn: Snowflake connection
        schema: Schema name to query
        
    Returns:
        List of table names
    """
    cursor = conn.cursor(DictCursor)
    try:
        # Get database name from connection
        database = conn.database or os.getenv('SNOWFLAKE_DATABASE')
        if not database:
            raise ValueError("Database name not found in connection and SNOWFLAKE_DATABASE not set")
        query = f"""
        SELECT table_name
        FROM {database}.information_schema.tables
        WHERE table_schema = '{schema.upper()}'
          AND table_type = 'BASE TABLE'
        ORDER BY table_name
        """
        cursor.execute(query)
        tables = [row['TABLE_NAME'].lower() for row in cursor.fetchall()]
        return tables
    except Exception as e:
        print(f"❌ Error: Could not fetch tables from schema {schema}: {e}")
        sys.exit(1)
    finally:
        cursor.close()

def get_table_columns(conn, schema, table_name):
    """
    Get column names and types from a Snowflake table.
    
    Args:
        conn: Snowflake connection
        schema: Schema name
        table_name: Table name
    
    Returns:
        List of tuples: [(column_name, data_type), ...]
    """
    cursor = conn.cursor(DictCursor)
    try:
        # Get database name from connection
        database = conn.database or os.getenv('SNOWFLAKE_DATABASE')
        if not database:
            raise ValueError("Database name not found in connection and SNOWFLAKE_DATABASE not set")
        # Query information schema for column details
        query = f"""
        SELECT 
            column_name,
            data_type
        FROM {database}.information_schema.columns
        WHERE table_schema = '{schema.upper()}'
          AND table_name = '{table_name.upper()}'
        ORDER BY ordinal_position
        """
        cursor.execute(query)
        columns = [(row['COLUMN_NAME'].lower(), row['DATA_TYPE']) for row in cursor.fetchall()]
        return columns
    except Exception as e:
        print(f"⚠️  Warning: Could not fetch columns for {table_name}: {e}")
        return None
    finally:
        cursor.close()

def is_timestamp_column(data_type):
    """Check if a column is a timestamp type."""
    timestamp_types = ['TIMESTAMP_NTZ', 'TIMESTAMP_LTZ', 'TIMESTAMP_TZ', 'TIMESTAMP']
    return any(ts_type in data_type.upper() for ts_type in timestamp_types)

def parse_existing_model(file_path: Path) -> Dict:
    """
    Parse an existing model file to extract its structure.
    
    Returns:
        Dict with 'columns', 'config', 'source' keys
    """
    if not file_path.exists():
        return None
    
    with open(file_path, 'r') as f:
        content = f.read()
    
    # Extract config block
    config_match = re.search(r'\{\{[\s\n]*config\((.*?)\)\s*\}\}', content, re.DOTALL)
    config = config_match.group(0) if config_match else None
    
    # Extract source reference
    source_match = re.search(r"source\('([^']+)',\s*'([^']+)'\)", content)
    source = (source_match.group(1), source_match.group(2)) if source_match else None
    
    # Extract column definitions from the SELECT clause
    # Match from 'select' to 'from'
    select_match = re.search(r'select\s+(.*?)\s+from\s+', content, re.DOTALL | re.IGNORECASE)
    
    columns = {}
    if select_match:
        select_clause = select_match.group(1)
        
        # Handle multiline columns - accumulate lines until we hit a comma at the end
        current_col_lines = []
        
        for line in select_clause.split('\n'):
            stripped = line.strip()
            if not stripped or stripped.startswith('--'):
                continue
            
            # Add this line to current column
            current_col_lines.append(stripped)
            
            # If this line ends with a comma, we have a complete column definition
            if stripped.endswith(','):
                # Join all lines for this column and remove trailing comma
                full_col = ' '.join(current_col_lines).rstrip(',').strip()
                
                # Extract column name (last word after 'as' or the column name itself)
                as_match = re.search(r'\s+as\s+(\w+)$', full_col, re.IGNORECASE)
                if as_match:
                    col_name = as_match.group(1)
                    columns[col_name] = full_col
                else:
                    # Simple column name
                    col_match = re.search(r'(\w+)$', full_col)
                    if col_match:
                        col_name = col_match.group(1)
                        columns[col_name] = full_col
                
                # Reset for next column
                current_col_lines = []
        
        # Handle the last column (no trailing comma)
        if current_col_lines:
            full_col = ' '.join(current_col_lines).strip()
            as_match = re.search(r'\s+as\s+(\w+)$', full_col, re.IGNORECASE)
            if as_match:
                col_name = as_match.group(1)
                columns[col_name] = full_col
            else:
                col_match = re.search(r'(\w+)$', full_col)
                if col_match:
                    col_name = col_match.group(1)
                    columns[col_name] = full_col
    
    return {
        'columns': columns,
        'config': config,
        'source': source,
        'full_content': content
    }

def generate_column_sql(col_name: str, data_type: str, is_date_only: bool = False, target_timezone: str = 'America/Los_Angeles') -> str:
    """
    Generate SQL for a single column.
    
    Args:
        col_name: Column name
        data_type: Column data type
        is_date_only: Whether this timestamp column should be cast as date
        target_timezone: Target timezone for timestamp conversion
        
    Returns:
        SQL string for the column
    """
    # Special handling for _fivetran_synced
    if col_name == '_fivetran_synced':
        return f"{col_name} as synced_on"
    elif is_timestamp_column(data_type):
        if is_date_only:
            return f"{col_name}::date as {col_name}"
        else:
            return f"convert_timezone('{target_timezone}', {col_name})::timestamp_ntz as {col_name}"
    else:
        return col_name

def compare_models(existing: Dict, new_columns: List[Tuple[str, str]], date_only_columns: Set[str]) -> Dict:
    """
    Compare existing model with new schema from Snowflake.
    
    Returns:
        Dict with 'added', 'removed', 'modified', 'unchanged' column lists
    """
    if not existing:
        return {
            'added': new_columns,
            'removed': [],
            'modified': [],
            'unchanged': []
        }
    
    existing_cols = existing['columns']
    new_col_dict = {col_name: data_type for col_name, data_type in new_columns}
    
    added = []
    modified = []
    unchanged = []
    
    # Check for new and modified columns
    for col_name, data_type in new_columns:
        is_date_only = col_name in date_only_columns
        new_sql = generate_column_sql(col_name, data_type, is_date_only)
        
        if col_name not in existing_cols:
            added.append((col_name, data_type))
        else:
            # Compare the SQL - strip whitespace for comparison
            existing_sql = existing_cols[col_name].strip()
            new_sql_stripped = new_sql.strip()
            
            if existing_sql != new_sql_stripped:
                modified.append((col_name, data_type))
            else:
                unchanged.append((col_name, data_type))
    
    # Check for removed columns
    removed = []
    for col_name in existing_cols:
        if col_name not in new_col_dict and col_name != 'synced_on':
            removed.append(col_name)
    
    return {
        'added': added,
        'removed': removed,
        'modified': modified,
        'unchanged': unchanged
    }

def check_if_date_only(conn, schema, table_name, column_name):
    """
    Check if a timestamp column only contains date values (no time component).
    
    Args:
        conn: Snowflake connection
        schema: Schema name
        table_name: Table name
        column_name: Column name to check
        
    Returns:
        True if column only has 00:00:00 times (is essentially a date), False otherwise
    """
    cursor = conn.cursor(DictCursor)
    try:
        # Check if any rows have non-zero time components
        # We sample the first 1000 rows for performance
        query = f"""
        SELECT 
            COUNT(*) as total_rows,
            COUNT({column_name}) as non_null_rows,
            COUNT(CASE 
                WHEN DATE_TRUNC('DAY', {column_name}) != {column_name} 
                THEN 1 
            END) as rows_with_time
        FROM {schema}.{table_name}
        LIMIT 1000
        """
        cursor.execute(query)
        result = cursor.fetchone()
        
        if result and result['TOTAL_ROWS'] > 0:
            # If all values are NULL, keep as timestamp (don't cast to date)
            if result['NON_NULL_ROWS'] == 0:
                return False
            
            # If no non-null rows have time component, it's a date-only column
            return result['ROWS_WITH_TIME'] == 0
        
        # Default to False if we can't determine
        return False
    except Exception as e:
        # If we can't check, assume it has time (safer default)
        print(f"    ⚠️  Could not check if {column_name} is date-only: {e}")
        return False
    finally:
        cursor.close()

def generate_sql(schema, table_name, columns, date_only_columns=None, target_timezone='America/Los_Angeles', use_alias=False):
    """
    Generate the SQL SELECT statement for a table.
    
    Args:
        schema: Source schema name
        table_name: Source table name
        columns: List of (column_name, data_type) tuples
        date_only_columns: Set of column names that should be treated as dates
        target_timezone: Timezone for timestamp conversion
        use_alias: Whether to add alias config (for models with cleaned_ prefix)
    
    Returns:
        SQL string
    """
    if not columns:
        # Fallback if we couldn't get columns
        return f"select *\nfrom {{{{ source('{schema}', '{table_name}') }}}}"
    
    if date_only_columns is None:
        date_only_columns = set()
    
    # Build the SELECT clause
    select_lines = []
    for col_name, data_type in columns:
        is_date_only = col_name in date_only_columns
        col_sql = generate_column_sql(col_name, data_type, is_date_only, target_timezone)
        select_lines.append(f"    {col_sql}")
    
    select_clause = ",\n".join(select_lines)
    
    # Build the full SQL
    # Use alias to set the table name in the database when there's a naming conflict
    if use_alias:
        sql = f"""{{{{
    config(
        materialized='incremental',
        unique_key='id',
        alias='{schema}__{table_name}'
    )
}}}}

select
{select_clause}
from {{{{ source('{schema}', '{table_name}') }}}}
{{% if is_incremental() %}}
    where _fivetran_synced > (select max(synced_on) from {{{{ this }}}})
{{% endif %}}
"""
    else:
        sql = f"""{{{{
    config(
        materialized='incremental',
        unique_key='id'
    )
}}}}

select
{select_clause}
from {{{{ source('{schema}', '{table_name}') }}}}
{{% if is_incremental() %}}
    where _fivetran_synced > (select max(synced_on) from {{{{ this }}}})
{{% endif %}}
"""
    
    return sql

def create_model(schema, table_name, conn, output_dir=None, check_date_only=True, update_existing=False):
    """
    Create or update a model file with actual SQL.
    
    Args:
        schema: The source schema name (e.g., 'my_schema', 'staging')
        table_name: The source table name (e.g., 'users', 'orders')
        conn: Snowflake connection
        output_dir: Directory to create the model in (defaults to models/cleaned/{schema})
        check_date_only: Whether to check if timestamp columns are date-only (default: True)
        update_existing: Whether to update existing files (default: False)
    """
    
    # Default output directory based on schema
    if output_dir is None:
        output_dir = f"models/cleaned/{schema}"
    
    # Check if a model with this name already exists in the project
    # Search for the pattern in dbt_packages/{schema}/models/
    standard_name = f"{schema}__{table_name}"
    
    # Check if the standard name exists in the schema package
    package_path = Path(f"dbt_packages/{schema}/models")
    has_conflict = False
    
    if package_path.exists():
        # Search for any file with this model name in the package
        for file in package_path.rglob(f"{standard_name}.sql"):
            has_conflict = True
            break
    
    # Use 'cleaned_' prefix only if there's a conflict
    if has_conflict:
        model_name = f"cleaned_{schema}__{table_name}"
        print(f"⚠️  Conflict detected with {schema} package, using prefix: {model_name}")
    else:
        model_name = f"{schema}__{table_name}"
    
    file_path = Path(output_dir) / f"{model_name}.sql"
    
    # Check if file exists and handle accordingly
    existing_model = None
    if file_path.exists():
        if not update_existing:
            print(f"⏭️  Skipping {table_name} (file already exists: {model_name}.sql)")
            return None
        else:
            # Parse existing model for comparison
            existing_model = parse_existing_model(file_path)
            print(f"🔄 Updating existing model: {model_name}.sql")
    
    # Get table columns from Snowflake
    print(f"📊 Fetching schema for {table_name}...", end=" ")
    columns = get_table_columns(conn, schema, table_name)
    
    if columns:
        print(f"({len(columns)} columns)")
    else:
        print("(using fallback)")
    
    # Check which timestamp columns are date-only (no time component)
    date_only_columns = set()
    if columns and check_date_only:
        timestamp_columns = [col_name for col_name, data_type in columns 
                           if is_timestamp_column(data_type) and col_name != '_fivetran_synced']
        
        if timestamp_columns:
            print(f"   🔍 Checking {len(timestamp_columns)} timestamp column(s) for date-only values...")
            
            for col_name in timestamp_columns:
                if check_if_date_only(conn, schema, table_name, col_name):
                    date_only_columns.add(col_name)
                    print(f"      ✓ {col_name} → will be cast as DATE")
            
            if not date_only_columns:
                print(f"      ✓ All timestamp columns have time components (or are NULL)")
    
    # If updating existing model, compare and show differences
    if existing_model:
        diff = compare_models(existing_model, columns, date_only_columns)
        
        has_changes = bool(diff['added'] or diff['removed'] or diff['modified'])
        
        if not has_changes:
            print(f"   ✅ No changes needed - model is up to date")
            return None
        
        # Show changes
        if diff['added']:
            print(f"   ➕ Adding {len(diff['added'])} column(s): {', '.join([c[0] for c in diff['added']])}")
        if diff['removed']:
            print(f"   ➖ Removing {len(diff['removed'])} column(s): {', '.join(diff['removed'])}")
        if diff['modified']:
            print(f"   🔄 Modifying {len(diff['modified'])} column(s): {', '.join([c[0] for c in diff['modified']])}")
    
    # Generate SQL content, use alias only if there's a naming conflict
    content = generate_sql(schema, table_name, columns, date_only_columns, use_alias=has_conflict)
    
    # Create or update the file
    os.makedirs(output_dir, exist_ok=True)
    
    with open(file_path, 'w') as f:
        f.write(content)
    
    if existing_model:
        print(f"✅ Updated: {file_path}")
        return ('updated', str(file_path))
    else:
        print(f"✅ Created: {file_path}")
        return ('created', str(file_path))

def main():
    """Create cleansed models for a schema by reading tables from Snowflake."""
    
    # Parse command line arguments
    parser = argparse.ArgumentParser(
        description='Create cleansed dbt models from Snowflake schema tables',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Create models for all tables in a schema
  dotenv run python3 generate_cleansed_models.py --schema my_schema
  
  # Create/update a single table
  dotenv run python3 generate_cleansed_models.py --schema my_schema --tables users
  
  # Create/update multiple specific tables
  dotenv run python3 generate_cleansed_models.py --schema my_schema --tables users orders products
  
  # Update existing models with schema changes
  dotenv run python3 generate_cleansed_models.py --schema my_schema --tables users --update
  
  # Create models in custom output directory
  dotenv run python3 generate_cleansed_models.py --schema my_schema --output-dir models/staging/my_schema
  
  # Exclude specific tables and skip date-only check for faster processing
  dotenv run python3 generate_cleansed_models.py --schema my_schema --exclude audit_table --skip-date-check
        """
    )
    parser.add_argument(
        '--schema',
        required=True,
        help='Schema name to read tables from (e.g., my_schema, staging)'
    )
    parser.add_argument(
        '--tables',
        nargs='*',
        help='Specific table names to create models for (if not provided, creates for all tables)'
    )
    parser.add_argument(
        '--output-dir',
        help='Output directory for model files (default: models/cleaned/{schema})'
    )
    parser.add_argument(
        '--exclude',
        nargs='*',
        default=[],
        help='Table names to exclude (e.g., --exclude fivetran_audit backup_table)'
    )
    parser.add_argument(
        '--update',
        action='store_true',
        help='Update existing models with differences instead of skipping them'
    )
    parser.add_argument(
        '--skip-date-check',
        action='store_true',
        help='Skip checking if timestamp columns are date-only (faster but less accurate)'
    )
    
    args = parser.parse_args()
    schema = args.schema
    specific_tables = args.tables
    output_dir = args.output_dir
    exclude_tables = set(args.exclude)
    update_existing = args.update
    check_date_only = not args.skip_date_check
    
    if specific_tables:
        print(f"🚀 Creating/updating models for {len(specific_tables)} table(s) in schema: {schema}")
    else:
        print(f"🚀 Creating models for all tables in schema: {schema}")
    
    print("📡 Connecting to Snowflake...")
    
    # Connect to Snowflake
    conn = get_snowflake_connection(schema)
    print("✅ Connected to Snowflake\n")
    
    try:
        # Determine which tables to process
        if specific_tables:
            # Use the specific tables provided
            tables_to_create = specific_tables
            print(f"📋 Processing {len(tables_to_create)} specified table(s)\n")
        else:
            # Get all tables from the schema
            print(f"📋 Fetching tables from {schema} schema...")
            all_tables = get_schema_tables(conn, schema)
            
            # Filter out excluded tables
            tables_to_create = [t for t in all_tables if t not in exclude_tables]
            
            print(f"✅ Found {len(all_tables)} tables ({len(tables_to_create)} after exclusions)\n")
            
            if exclude_tables:
                print(f"⏭️  Excluding: {', '.join(sorted(exclude_tables))}\n")
        
        # Create or update models for each table
        created_files = []
        updated_files = []
        skipped_files = []
        
        for table_name in tables_to_create:
            result = create_model(schema, table_name, conn, output_dir, check_date_only, update_existing)
            if result:
                status, file_path = result
                if status == 'updated':
                    updated_files.append(file_path)
                else:
                    created_files.append(file_path)
            else:
                skipped_files.append(table_name)
        
        # Summary
        print(f"\n{'='*60}")
        print(f"📊 Summary:")
        if created_files:
            print(f"   ✅ Created: {len(created_files)} model(s)")
        if updated_files:
            print(f"   🔄 Updated: {len(updated_files)} model(s)")
        if skipped_files:
            print(f"   ⏭️  Skipped: {len(skipped_files)} model(s) (no changes or already exists)")
        
        print(f"\n📁 Output directory: {output_dir or f'models/cleaned/{schema}'}")
        
        if created_files or updated_files:
            print("\n📝 Next steps:")
            print(f"1. Review the generated/updated SQL files")
            print(f"2. Test with: dbt run --select {schema}__<table_name>")
            print(f"3. Run all: dbt run --select models/cleaned/{schema}")
    finally:
        conn.close()
        print("\n✅ Snowflake connection closed")

if __name__ == "__main__":
    main()
