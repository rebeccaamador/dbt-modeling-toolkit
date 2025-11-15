# dbt Modeling Toolkit

A collection of Python scripts to automate dbt model generation for Snowflake data sources, including Fivetran schemas, Kafka realtime sinks, and Kafka S3 external sources.

## Overview

This toolkit provides three main scripts to help automate the creation of dbt models:

1. **`generate_cleansed_models.py`** - Generate cleansed dbt models from Snowflake schemas (e.g., Fivetran sources)
2. **`generate_kafka_realtime_models.py`** - Create dbt extraction layer for Kafka realtime sink topics
3. **`generate_kafka_s3_sources.py`** - Bootstrap Kafka S3 external sources in dbt

## Prerequisites

- Python 3.7+
- Access to Snowflake (for schema discovery)
- dbt installed and configured
- Snowflake connector for Python (for schema discovery features)

## Installation

1. Clone this repository:
```bash
git clone <repository-url>
cd dbt-modeling-toolkit
```

2. Install dependencies:
```bash
pip install -r requirements.txt
```

3. Set up environment variables (create a `.env` file or export them):
```bash
# Snowflake connection (required for generate_cleansed_models.py and schema discovery)
export SNOWFLAKE_USER="your_user"
export SNOWFLAKE_ACCOUNT="your_account"
export SNOWFLAKE_WAREHOUSE="your_warehouse"
export SNOWFLAKE_DATABASE="your_database"
export SNOWFLAKE_ROLE="your_role"

# Optional: For Kafka S3 sink
export KAFKA_S3_DATABASE="your_kafka_database"
export KAFKA_S3_STAGE="your_kafka_stage"
```

## Scripts

### 1. generate_cleansed_models.py

Generates cleansed dbt models by querying Snowflake for table schemas. Automatically handles timestamp conversions, date-only detection, and incremental model configuration.

#### Usage

```bash
# Create all models in a schema
python3 generate_cleansed_models.py --schema my_schema

# Create one specific model
python3 generate_cleansed_models.py --schema my_schema --tables users

# Update multiple existing models
python3 generate_cleansed_models.py --schema my_schema --tables users orders products --update

# Bulk update all models (detect changes)
python3 generate_cleansed_models.py --schema my_schema --update

# Create models in custom output directory
python3 generate_cleansed_models.py --schema my_schema --output-dir models/staging/my_schema

# Exclude specific tables and skip date-only check for faster processing
python3 generate_cleansed_models.py --schema my_schema --exclude audit_table --skip-date-check
```

#### Features

- Automatic schema discovery from Snowflake
- Timestamp timezone conversion (defaults to America/Los_Angeles)
- Automatic detection of date-only timestamp columns
- Incremental model configuration with unique keys
- Conflict detection with existing dbt package models
- Schema change detection and updates

#### Environment Variables

- `SNOWFLAKE_USER` - Snowflake username (required)
- `SNOWFLAKE_ACCOUNT` - Snowflake account identifier (required)
- `SNOWFLAKE_WAREHOUSE` - Snowflake warehouse name (required)
- `SNOWFLAKE_DATABASE` - Snowflake database name (required)
- `SNOWFLAKE_ROLE` - Snowflake role name (required)

### 2. generate_kafka_realtime_models.py

Creates dbt extraction layer for Kafka topics that are ingested via realtime sink. Generates source definitions and staging models with automatic schema discovery.

#### Usage

```bash
# Basic usage with manual fields
python3 generate_kafka_realtime_models.py \
  --topic my_topic.events.v1 \
  --sources-file models/sources.yml \
  --models-dir models \
  --fields id,timestamp,user_id,event_type

# Auto-discover schema from Snowflake
python3 generate_kafka_realtime_models.py \
  --topic my_topic.events.v1 \
  --sources-file models/sources.yml \
  --models-dir models \
  --auto-discover \
  --snowflake-account my_account \
  --snowflake-user my_user \
  --snowflake-warehouse my_warehouse \
  --snowflake-database my_database

# Dry run to preview changes
python3 generate_kafka_realtime_models.py \
  --topic my_topic.events.v1 \
  --sources-file models/sources.yml \
  --models-dir models \
  --fields id,timestamp,user_id \
  --dry-run
```

#### Features

- Automatic schema discovery from Snowflake
- Array field detection and flattening
- Surrogate key generation
- Type inference and casting
- Source definition management
- Incremental model configuration

#### Customization

Before using, customize the following in the script:

1. **Unique ID patterns** (line ~239): Add your unique ID field patterns
2. **Topic patterns** (line ~267): Add topic naming patterns for unique key inference
3. **Kafka header field** (line ~399): Replace `ce_id` with your actual Kafka header field name
4. **Tag logic** (line ~465): Customize dbt tag assignment based on topic names

### 3. generate_kafka_s3_sources.py

Bootstrap Kafka external sources in dbt for topics that land in S3. Generates external table source definitions and staging models.

#### Usage

```bash
# Create external source for a topic
python3 generate_kafka_s3_sources.py \
  --topic my_topic.events.v1 \
  --value-type json \
  --database my_kafka_database \
  --stage my_kafka_stage

# Using environment variables
export KAFKA_S3_DATABASE="my_kafka_database"
export KAFKA_S3_STAGE="my_kafka_stage"
python3 generate_kafka_s3_sources.py \
  --topic my_topic.events.v1 \
  --value-type json

# Dry run to preview changes
python3 generate_kafka_s3_sources.py \
  --topic my_topic.events.v1 \
  --value-type json \
  --database my_kafka_database \
  --stage my_kafka_stage \
  --dry-run
```

#### Features

- External table source definition generation
- Automatic model file generation
- SQL formatting with sqlfluff (if available)
- Alphabetical source entry insertion

#### Environment Variables

- `KAFKA_S3_DATABASE` - Snowflake database name for Kafka S3 sources
- `KAFKA_S3_STAGE` - Snowflake stage name for Kafka S3 sources

## Configuration

### Environment Variables

All scripts support environment variables for configuration. Create a `.env` file in the repository root (make sure it's in `.gitignore`):

```bash
# Snowflake Connection
SNOWFLAKE_USER=your_user
SNOWFLAKE_ACCOUNT=your_account
SNOWFLAKE_WAREHOUSE=your_warehouse
SNOWFLAKE_DATABASE=your_database
SNOWFLAKE_ROLE=your_role

# Kafka S3 Configuration
KAFKA_S3_DATABASE=your_kafka_database
KAFKA_S3_STAGE=your_kafka_stage
```

Then use `dotenv` to run scripts:
```bash
pip install python-dotenv
dotenv run python3 generate_cleansed_models.py --schema my_schema
```

## Customization

### Kafka Header Field

In `generate_kafka_realtime_models.py`, the script uses `meta__kafka_headers:ce_id` as a unique identifier. If your Kafka setup uses a different header field, update the references in the `generate_dbt_model` function (around lines 399-414).

### Unique Key Patterns

Customize unique key detection by modifying:
- `infer_unique_key_from_fields()` - Add patterns for unique ID fields in your data
- `infer_unique_key_from_topic()` - Add topic naming patterns for automatic unique key inference

### Tag Assignment

Modify the tag assignment logic in `generate_kafka_realtime_models.py` (around line 465) to match your dbt tagging strategy.

## Output Structure

### generate_cleansed_models.py
```
models/
  cleaned/
    {schema}/
      {schema}__{table}.sql
```

### generate_kafka_realtime_models.py
```
models/
  staging/
    kafka_realtime/
      {topic}__extracted.sql
models/
  sources.yml (updated)
```

### generate_kafka_s3_sources.py
```
models/
  staging/
    kafka/
      external/
        _kafka_external__sources.yml (updated)
        stg_kafka__{topic}__external.sql
      stg_kafka__{topic}.sql
```

## Troubleshooting

### Snowflake Connection Issues

- Ensure all required environment variables are set
- Verify Snowflake credentials and permissions
- Check that your IP is whitelisted (if required)
- For SSO authentication, ensure browser authentication is configured

### Schema Discovery Fails

- Verify table exists in the specified schema
- Check that you have SELECT permissions on the table
- Ensure the table has data (empty tables may cause issues)

### Model Generation Issues

- Check that output directories exist or can be created
- Verify dbt project structure matches expected paths
- Review generated SQL for syntax errors

## Contributing

Contributions are welcome! Please:

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests if applicable
5. Submit a pull request

## License

See [LICENSE](LICENSE) file for details.

## Support

For issues, questions, or contributions, please open an issue on GitHub.

