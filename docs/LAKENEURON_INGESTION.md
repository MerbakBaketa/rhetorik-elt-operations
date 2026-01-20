# Lakeneuron Ingestion System

## Introduction
The Lakeneuron ingestion system is used to ingest data into the Lakeneuron Datalake. It's a system made up of dags, tables and views used to ingest source data. The Lakeneuron ingestion system plays the role of EL in the ELT system.

## Components
The different components of the Lakeneuron ingestion system are:
1. The Input table: The table which contains the raw data feed in the DataLake.
2. The Ingestion dag: The Airflow dag used to extract the data from its source and insert it into the Input Table.
3. The 4 ingestion views: The latest feed, the second latest feed, the All time feed and the latest ingestion stats view related to the data feed being ingested.
4. The data feed ingestion stats table: The table which contains all feed ingestion statistics.

In this repo, we are only concerned with the first two components.

### The Input table
The input table is the table that contains the raw data needed from the feed data. The input table can contains data from multiple batch.

The input table is organized by batch_date.

We have two options for the Input table depending on the format of the source data. It can either contain JSON data or columnar data in case of data coming from CSV.

For all new tables, the following informations are required to create the input table:
- The source name: It will be used as the schema in the database RHETORIK_DATALAKE
- The feed name: It will be the name of the input table.
- The id field: This is the column or field in the feed that uniquely identify each records. If the data doesn't have a unique identifier, it can be created by a combinaison of two or multiple fields that uniquely identify each record.
- The type of feed: It can be either Firmographic, Technographic, Profile, Job_Posting, etc.
- The entity prefix: The entity prefix is dependent on the Feed type and can be found in [the feed name  document](https://rhetorik.atlassian.net/wiki/spaces/NEX/pages/2441936897/feed)

#### Table structure

##### Common fields
Each table in the source should have the following fields:

- content_hash: The MD5 hash of the data.
- batch_name: The name of the batch, usually the name of the file containing the records.
- bath_date: The date when the file was received.
- added_dt: The timestamp where the record was added to the table.

##### JSON TABLE
In addition to the common fields, the JSON TABLE should have the following columns:
- data: A representation of each record. 

Here is an example of the table creation script:

```sql
CREATE TABLE IF NOT EXISTS SOURCE_NAME.FEED_NAME(
    data variant,
    id varchar,
    content_hash varchar,
    batch_name varchar,
    batch_date TIMESTAMP_LTZ(9),
    added_dt TIMESTAMP_LTZ(9)
)
```

Here is an example of the ingestion:

```sql
COPY INTO SOURCE_NAME.FEED_NAME(
    data,
    id,
    content_hash,
    batch_name,
    batch_date,
    added_t
) FROM (
    SELECT
      $1,
      '<entity-id>-<feed-id>-' || MD5($1:id::varchar),
      MD5($1::varchar) as content_hash,
      split_part(metadata$filename, '/',2)::varchar as batch_name,
      to_date(regexp_substr(batch_name, 'Rhetorik_([0-9-]+)i[.]csv', 1, 1, 'c', 1), 'YYYY-MM-DD') as batch_date,
      current_timestamp() 
      FROM @WORKSPACE.s3_output/source_name/feed_name
)
file_format = (type = json, compression = gzip)
```

##### CSV TABLE
In addition to the common fields, the CSV TABLE should have all the common fields and all fields found in the source.

Here is an example of the table creation script:
```sql
CREATE TABLE IF NOT EXISTS SOURCE_NAME.FEED_NAME(
    url varchar,
    company varchar,
    install_country varchar,
    id varchar,
    content_hash varchar,
    batch_name varchar,
    batch_date TIMESTAMP_LTZ(9),
    added_dt TIMESTAMP_LTZ(9)
)
```

Here is an example of the ingestion:

```sql
COPY INTO SOURCE_NAME.FEED_NAME(
    url,
    company,
    install_country,
    id,
    changed_dt,
    content_hash,
    batch_name,
    batch_date,
    added_dt
)
FROM (
    SELECT
      $1::string as url,
      $2::string as company,
      $3::string as install_country,
      '<entity-prefix>-<feed-id>-' || md5(coalesce(url, '') || coalesce(company, '')) as id,
      MD5($1::varchar) as content_hash,
      split_part(metadata$filename, '/',2)::varchar as batch_name,
      to_date(regexp_substr(batch_name, 'Rhetorik_([0-9-]+)i[.]csv', 1, 1, 'c', 1), 'YYYY-MM-DD') as batch_date,
      current_timestamp() 
      FROM @WORKSPACE.s3_output/source_name/feed_name
)
file_format = (type = json, compression = gzip)
```

### The Ingestion dag

Ingestion dags are orchestration that allow bringing data from the source to the datalake and persist batch stats after ingesting.

To add a new ingestion dags, you can use one of the exising ingestion dag templates:

- ingest_from_ftp_to_snowflake: This dag is used to ingest data coming from an ftp source (FTP, SFTP)
- ingest_from_s3_to_snowflake: This dag is used to ingest data coming from an s3 source.

Each ingestion should be added to the [lakeneuron_ingestion_dags.yml](../src/airflow/lakeneuron_ingestion_dags.yml)configuration file.